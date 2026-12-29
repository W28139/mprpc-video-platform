#include "video_platform/redis_client.h"

#include <hiredis/hiredis.h>

#include <cstdarg>
#include <cstdio>

#include "mprpcapplication.h"
#include "wevix_muduo/AsyncLogger.h"

namespace video_platform {

RedisClient& RedisClient::GetInstance()
{
    static RedisClient instance;
    return instance;
}

bool RedisClient::Init()
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto& cfg = MprpcApplication::GetConfig();

    // 开关：显式 redis_enable=0 直接禁用（用于故障演练 / 纯降级部署）
    enabled_ = cfg.LoadInt("redis_enable", 1, 0, 1) != 0;
    host_    = cfg.Load("redis_host");
    if (host_.empty()) host_ = "127.0.0.1";
    port_    = cfg.LoadInt("redis_port", 6379, 1, 65535);

    inited_ = true;
    if (!enabled_)
    {
        LOG_INFO("RedisClient disabled by config (redis_enable=0)");
        return false;
    }

    if (Connect())
    {
        LOG_INFO("RedisClient connected to %s:%d", host_.c_str(), port_);
        return true;
    }

    enabled_ = false;
    LOG_WARN("RedisClient connect to %s:%d failed, degrade to local "
             "cache/RPC fallback (MySQL remains source of truth)",
             host_.c_str(), port_);
    return false;
}

bool RedisClient::Connect()
{
    // 2s 连接超时 + 2s 命令超时，Redis 故障不阻塞业务线程
    struct timeval timeout {2, 0};
    ctx_ = redisConnectWithTimeout(host_.c_str(), port_, timeout);
    if (ctx_ == nullptr)
    {
        LOG_WARN("RedisClient: OOM allocating redisContext");
        return false;
    }
    if (ctx_->err)
    {
        LOG_WARN("RedisClient: connect error: %s", ctx_->errstr);
        redisFree(ctx_);
        ctx_ = nullptr;
        return false;
    }
    redisSetTimeout(ctx_, timeout);
    return true;
}

redisReply* RedisClient::ExecLocked(const char* fmt, ...)
{
    if (!inited_ || !enabled_ || ctx_ == nullptr) return nullptr;

    va_list ap;
    va_start(ap, fmt);
    redisReply* reply = static_cast<redisReply*>(redisvCommand(ctx_, fmt, ap));
    va_end(ap);

    if (reply == nullptr)
    {
        // 连接已断（或 Redis 重启/网络抖动）：重建连接重试 1 次
        LOG_WARN("RedisClient: command failed (%s), reconnecting and retry once",
                 ctx_ && ctx_->err ? ctx_->errstr : "unknown error");
        redisFree(ctx_);
        ctx_ = nullptr;
        if (!Connect()) return nullptr;

        va_start(ap, fmt);
        reply = static_cast<redisReply*>(redisvCommand(ctx_, fmt, ap));
        va_end(ap);
        if (reply == nullptr)
        {
            LOG_WARN("RedisClient: retry failed (%s), degrade for this call",
                     ctx_ && ctx_->err ? ctx_->errstr : "unknown error");
            return nullptr;
        }
    }
    return reply;
}

bool RedisClient::HSet(const std::string& key, const std::string& field,
                       const std::string& value)
{
    std::lock_guard<std::mutex> lock(mutex_);
    redisReply* reply = ExecLocked("HSET %s %s %s",
                                   key.c_str(), field.c_str(), value.c_str());
    if (reply == nullptr) return false;
    bool ok = reply->type == REDIS_REPLY_INTEGER;  // HSET 返回 1（新增）/ 0（覆盖）
    freeReplyObject(reply);
    return ok;
}

bool RedisClient::HGetAll(const std::string& key,
                          std::vector<std::pair<std::string, std::string>>& out)
{
    out.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    redisReply* reply = ExecLocked("HGETALL %s", key.c_str());
    if (reply == nullptr) return false;

    // 数组：field/value 成对出现；key 不存在时返回空数组
    if (reply->type == REDIS_REPLY_ARRAY && reply->elements % 2 == 0)
    {
        out.reserve(reply->elements / 2);
        for (size_t i = 0; i + 1 < reply->elements; i += 2)
        {
            redisReply* f = reply->element[i];
            redisReply* v = reply->element[i + 1];
            if (f->type == REDIS_REPLY_STRING && v->type == REDIS_REPLY_STRING)
                out.emplace_back(std::string(f->str, f->len),
                                 std::string(v->str, v->len));
        }
    }
    freeReplyObject(reply);
    return true;
}


/////////////////////////////////////
// 分布式锁的设计
////////////////////////////////////
bool RedisClient::Get(const std::string& key, std::string& out, bool& found)
{
    found = false;
    std::lock_guard<std::mutex> lock(mutex_);
    redisReply* reply = ExecLocked("GET %s", key.c_str());
    if (reply == nullptr) return false;

    if (reply->type == REDIS_REPLY_STRING)
    {
        out = std::string(reply->str, reply->len);
        found = true;
    }
    // nil（key 不存在）不算失败
    freeReplyObject(reply);
    return true;
}

bool RedisClient::SetNxEx(const std::string& key, const std::string& value,
                          int64_t ttl_sec)
{
    std::lock_guard<std::mutex> lock(mutex_);
    // SET key value NX EX ttl：仅当 key 不存在时设置。
    // 成功 → +OK；key 已存在 → nil（不是失败，返回 false 表示未取得锁）
    redisReply* reply = ExecLocked("SET %s %s NX EX %lld", key.c_str(),
                                   value.c_str(), static_cast<long long>(ttl_sec));
    if (reply == nullptr) return false;
    bool ok = reply->type == REDIS_REPLY_STATUS;
    freeReplyObject(reply);
    return ok;
}

bool RedisClient::Del(const std::string& key)
{
    std::lock_guard<std::mutex> lock(mutex_);
    redisReply* reply = ExecLocked("DEL %s", key.c_str());
    if (reply == nullptr) return false;
    bool ok = reply->type == REDIS_REPLY_INTEGER;
    freeReplyObject(reply);
    return ok;
}

bool RedisClient::ReleaseLock(const std::string& key, const std::string& value)
{
    static const char* kScript =
        "if redis.call('get', KEYS[1]) == ARGV[1] then "
        "return redis.call('del', KEYS[1]) else return 0 end";

    std::lock_guard<std::mutex> lock(mutex_);
    redisReply* reply = ExecLocked("EVAL %s 1 %s %s",
                                   kScript, key.c_str(), value.c_str());
    if (reply == nullptr) return false;
    bool ok = (reply->type == REDIS_REPLY_INTEGER && reply->integer == 1);
    freeReplyObject(reply);
    return ok;
}

} // namespace video_platform
