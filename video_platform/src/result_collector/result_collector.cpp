#include <string>
#include <cstdlib>
#include <algorithm>
#include <mutex>
#include <thread>
#include <atomic>
#include <chrono>
#include <unordered_set>
#include "result.pb.h"
#include "scheduler.pb.h"
#include "mprpcapplication.h"
#include "mprpcchannel.h"
#include "mprpccontroller.h"
#include "rpcprovider.h"
#include "wevix_muduo/AsyncLogger.h"
#include "video_platform/common_store.h"
#include "video_platform/mysql_pool.h"
#include "video_platform/ffmpeg_executor.h"

using namespace video_platform;


class ResultCollectorServiceImpl : public ResultCollectorService {
public:
    static void TerminalSweepLoop(std::atomic<bool>& stop_flag);

    // Worker 执行完成后上报 shard 结果
    void ReportShardResult(::google::protobuf::RpcController* controller,
                           const ::ReportShardResultRequest* request,
                           ::ReportShardResultResponse* response,
                           ::google::protobuf::Closure* done) override
    {
        HandleReportShardResult(request, response);
        done->Run();
    }

    // HandleReportShardResult — 接收并聚合 Worker 上报的 shard 执行结果
    static void HandleReportShardResult(const ::ReportShardResultRequest* request,
                                        ::ReportShardResultResponse* response)
    {
        const std::string& shard_id   = request->shard_id();
        const std::string& job_id     = request->job_id();
        const std::string& worker_id  = request->worker_id();
        const std::string& attempt_id = request->attempt_id();

        LOG_INFO("ResultCollectorService::ReportShardResult job_id=%s, shard_id=%s, "
                 "worker=%s, attempt=%s, success=%d, exit_code=%d, elapsed=%lldms",
                 job_id.c_str(),
                 shard_id.c_str(),
                 worker_id.c_str(),
                 attempt_id.c_str(),
                 request->is_success(),
                 request->exit_code(),
                 (long long)request->elapsed_ms());

        // 1. 从 MySQL 获取 shard
        auto shard_opt = ShardStore::GetInstance().Get(shard_id);
        if (!shard_opt.has_value())
        {
            LOG_ERROR("ResultCollectorService::ReportShardResult shard_id=%s not found "
                      "in MySQL (job=%s), rejecting result", shard_id.c_str(), job_id.c_str());
            response->set_error_code(1);
            response->set_error_msg("shard not found: " + shard_id);
            response->set_accepted(false);
            response->set_job_done(false);
            return;
        }
        auto shard = shard_opt.value();

        // 2. attempt_id fencing 校验：只有"当前 RUNNING 的 attempt"的结果才允许落库。
        //    正向不变量（替代旧的"重试次数比较 + 三个终态白名单"）：
        //    - WAITING（已被 RescheduleShard/超时/离线重置，attempt_id 已清空）
        //      与旧 attempt 的迟到结果一律拒绝，不得覆盖重置后的状态；
        //    - SUCCESS / 同 attempt 的 FAILED / CANCELED 属于重复或迟到上报，
        //      保持 accepted=true 幂等应答（Worker 端把 accepted=false 视作确定性拒绝，
        //      已落库结果的重复上报不应触发 Worker 的 ERROR 重试链）。
        const bool same_attempt = (shard.attempt_id == attempt_id);
        const bool is_running   = (shard.status == static_cast<int32_t>(ShardStatus::SHARD_RUNNING));
        if (!(is_running && same_attempt))
        {
            // 幂等检查1：已 SUCCESS 的不再处理
            if (shard.status == static_cast<int32_t>(ShardStatus::SHARD_SUCCESS))
            {
                LOG_INFO("ResultCollectorService: shard %s already SUCCESS (idempotent)",
                         shard_id.c_str());
                response->set_error_code(0);
                response->set_error_msg("");
                response->set_accepted(true);
                response->set_job_done(CheckJobDone(job_id));
                return;
            }

            // 幂等检查2：同 attempt 的重复上报直接忽略
            if (shard.status == static_cast<int32_t>(ShardStatus::SHARD_FAILED)
                && same_attempt)
            {
                LOG_INFO("ResultCollectorService: shard %s already processed for same "
                         "attempt=%s (status=%d, idempotent, fix #8/#3)",
                         shard_id.c_str(), attempt_id.c_str(), shard.status);
                response->set_error_code(0);
                response->set_error_msg("duplicate result for same attempt, ignored");
                response->set_accepted(true);
                response->set_job_done(CheckJobDone(job_id));
                return;
            }

            // 幂等检查3：已 CANCELED 的不再处理（迟到结果不得翻回 SUCCESS/FAILED）
            if (shard.status == static_cast<int32_t>(ShardStatus::SHARD_CANCELED))
            {
                LOG_INFO("ResultCollectorService: shard %s already CANCELED, ignoring "
                         "late result (attempt=%s, success=%d)",
                         shard_id.c_str(), attempt_id.c_str(),
                         static_cast<int>(request->is_success()));
                response->set_error_code(0);
                response->set_error_msg("shard canceled, late result ignored");
                response->set_accepted(true);
                response->set_job_done(CheckJobDone(job_id));
                return;
            }

            // 其余情况：status=WAITING / attempt 不匹配 / FAILED 但 attempt 不同 → 过期结果
            LOG_INFO("ResultCollectorService: rejecting stale result for shard %s "
                     "(status=%d, incoming attempt=%s, stored attempt=%s)",
                     shard_id.c_str(), shard.status,
                     attempt_id.c_str(), shard.attempt_id.c_str());
            response->set_error_code(0);
            response->set_error_msg("stale result from old attempt, ignored");
            response->set_accepted(false);
            response->set_job_done(false);
            return;
        }

        // 3. 更新 shard 状态，记录最新的shard
        {
            int from_status = shard.status;
            shard.status = request->is_success()
                ? static_cast<int32_t>(ShardStatus::SHARD_SUCCESS)
                : static_cast<int32_t>(ShardStatus::SHARD_FAILED);
            shard.attempt_id = attempt_id;
            shard.assigned_worker_id = worker_id;
            shard.output_path = request->output_path();
            shard.updated_at = NowMs();
            // CAS 返回值必须检查：读库到写库之间 Scheduler 可能已把 shard 推进
            // （超时重置/取消/新 attempt），CAS 失败说明本次结果已过期，
            // 不得继续走 RescheduleShard / CheckJobDone
            if (!ShardStore::GetInstance().UpdateIfStatus(
                    shard_id, {from_status}, shard.version, shard))
            {
                LOG_WARN("ResultCollectorService: shard %s CAS update failed "
                         "(concurrent state change), discarding result "
                         "(attempt=%s, from_status=%d)",
                         shard_id.c_str(), attempt_id.c_str(), from_status);
                response->set_error_code(0);
                response->set_error_msg("stale result, concurrent state change");
                response->set_accepted(false);
                response->set_job_done(false);
                return;
            }
        }

        LOG_INFO("ResultCollectorService: shard %s → %s (attempt=%s)",
                 shard_id.c_str(),
                 request->is_success() ? "SUCCESS" : "FAILED",
                 attempt_id.c_str());

        // 5. 若执行失败，调用 Scheduler.RescheduleShard 触发重试
        if (!request->is_success())
        {
            LOG_INFO("ResultCollectorService: triggering RescheduleShard for %s (reason=WORKER_FAILED)",
                     shard_id.c_str());

            // RescheduleShard RPC 带重试+退避（3 次，各 1s/2s/4s 间隔）
            bool reschedule_ok = false;     // 区分RPC是否调用成功
            bool last_was_network = false;  // 区分网络失败与确定性拒绝
            for (int rs_attempt = 1; rs_attempt <= 3; ++rs_attempt)
            {
                if (rs_attempt > 1)
                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(500 * (1 << (rs_attempt - 1))));

                MprpcChannel sched_channel;
                SchedulerService_Stub sched_stub(&sched_channel);

                RescheduleShardRequest rs_req;
                rs_req.set_shard_id(shard_id);
                rs_req.set_job_id(job_id);
                rs_req.set_reason("WORKER_FAILED");
                // 携带本次上报的 attempt_id，Scheduler 按 attempt 幂等，重复触发不双倍消耗 retry_count
                rs_req.set_attempt_id(attempt_id);

                RescheduleShardResponse rs_resp;
                MprpcController rs_ctrl;
                rs_ctrl.SetTimeoutMs(5000);

                sched_stub.RescheduleShard(&rs_ctrl, &rs_req, &rs_resp, nullptr);

                // 重试成功，break循环
                if (!rs_ctrl.Failed() && rs_resp.accepted())
                {
                    LOG_INFO("ResultCollectorService: RescheduleShard accepted for %s "
                             "(attempt %d)", shard_id.c_str(), rs_attempt);
                    reschedule_ok = true;
                    break;
                }
                // 失败分两类：网络/框架层失败（远端状态未知）与业务层确定性拒绝
                else if (rs_ctrl.Failed())
                {
                    last_was_network = true;
                    LOG_WARN("ResultCollectorService: RescheduleShard network failed "
                             "for %s (attempt %d/3): %s",
                             shard_id.c_str(), rs_attempt,
                             rs_ctrl.ErrorText().c_str());
                }
                else
                {
                    last_was_network = false;
                    LOG_WARN("ResultCollectorService: RescheduleShard rejected for %s "
                             "(attempt %d/3): %s",
                             shard_id.c_str(), rs_attempt,
                             rs_resp.error_msg().c_str());
                }
            }

            // 受理成功：Scheduler 已在同一 MySQL 行完成 FAILED → WAITING 推进，本地无需再写状态
            if (reschedule_ok)
            {
                LOG_INFO("ResultCollectorService: shard %s rescheduled by Scheduler "
                         "(row already advanced to WAITING)",
                         shard_id.c_str());
            }
            // 三次调用都在网络层失败：Scheduler 可能从未收到请求，保持 FAILED
            else if (last_was_network)
            {
                LOG_ERROR("ResultCollectorService: RescheduleShard FAILED after 3 "
                          "network retries for %s, keeping FAILED (no retry scheduled)",
                          shard_id.c_str());
            }
            // 确定性拒绝：保持 FAILED
            else
            {
                LOG_WARN("ResultCollectorService: RescheduleShard deterministically "
                         "rejected for %s (e.g. max retry), keeping FAILED",
                         shard_id.c_str());
            }
        }

        // 6. 判断 job 是否到达终态
        bool job_done = CheckJobDone(job_id);
        response->set_error_code(0);
        response->set_error_msg("");
        response->set_accepted(true);
        response->set_job_done(job_done);

        if (job_done)
        {
            LOG_INFO("ResultCollectorService: job %s reached terminal state", job_id.c_str());
        }
    }

private:
    // 检查 job 下所有 shard 是否都终态，是则进入 MarkJobTerminal
    static bool CheckJobDone(const std::string& job_id)
    {
        auto shards = ShardStore::GetInstance().ListByJob(job_id);
        if (shards.empty()) return false;

        // 从 JobStore（MySQL）获取预期的 shard 总数
        int32_t expected_shard_count = 0;
        auto job_opt = JobStore::GetInstance().Get(job_id);
        if (job_opt.has_value())
        {
            expected_shard_count = job_opt->shard_count;
        }

        int success_count = 0;
        int failed_count = 0;
        int in_progress = 0;
        for (const auto& s : shards)
        {
            int st = s.status;
            if (st == static_cast<int32_t>(ShardStatus::SHARD_SUCCESS))
                ++success_count;
            else if (st == static_cast<int32_t>(ShardStatus::SHARD_FAILED)
                  || st == static_cast<int32_t>(ShardStatus::SHARD_CANCELED))
                ++failed_count;
            else
                ++in_progress;  
        }
        // 若仍然未知，则无法判定终态（defer 到下次 ReportShardResult）
        if (expected_shard_count <= 0)
        {
            LOG_INFO("ResultCollectorService::CheckJobDone job=%s: expected_shard_count "
                     "unknown after retries, deferring terminal decision", job_id.c_str());
            return false;
        }

        // 判定 JOB_SUCCESS：所有预期 shard 都 SUCCESS
        if (success_count >= expected_shard_count)
        {
            MarkJobTerminal(job_id, JobStatus::JOB_SUCCESS);
            LOG_INFO("ResultCollectorService::CheckJobDone job=%s: %d/%d SUCCESS → JOB_SUCCESS",
                     job_id.c_str(), success_count, expected_shard_count);
            return true;
        }

        // 判定 JOB_FAILED：没有进行中的 shard 且至少有一个 FAILED
        if (in_progress == 0 && failed_count > 0
            && success_count + failed_count >= expected_shard_count)
        {
            MarkJobTerminal(job_id, JobStatus::JOB_FAILED);
            LOG_INFO("ResultCollectorService::CheckJobDone job=%s: %d success, %d failed → JOB_FAILED",
                     job_id.c_str(), success_count, failed_count);
            return true;
        }

        // 还有进行中的 shard，继续等待
        LOG_INFO("ResultCollectorService::CheckJobDone job=%s: %d success, %d failed, "
                 "%d in-progress (%d/%d total) – still running",
                 job_id.c_str(), success_count, failed_count, in_progress,
                 success_count + failed_count + in_progress, expected_shard_count);
        return false;
    }

    // Merge 互斥集：防止并发/重复 merge 毁掉成品视频
    static std::mutex& MergeMutex() { static std::mutex m; return m; }
    static std::unordered_set<std::string>& MergingJobs() 
    {
        static std::unordered_set<std::string> s; 
        return s;
    }

    // MarkJobTerminal — job 进入终态后的统一处理
    static void MarkJobTerminal(const std::string& job_id, JobStatus status)
    {
        // 更新 JobStore（MySQL）
        auto job_opt = JobStore::GetInstance().Get(job_id);
        if (job_opt.has_value())
        {
            auto job = job_opt.value();
            // 状态单调性检查：只接受状态升级
            if (static_cast<int32_t>(status) > job.status)
            {
                int from_status = job.status;   // 快照前置状态
                job.status = static_cast<int32_t>(status);
                job.updated_at = NowMs();
                // 条件更新：仅当仍是快照状态时推进（防 Scheduler 并发覆盖）
                JobStore::GetInstance().UpdateIfStatus(job_id, {from_status}, job);
            }
        }
        else
        {
            // job 记录缺失（异常）：创建最小副本，避免终态判定失效
            JobRecord local_job;
            local_job.job_id     = job_id;
            local_job.status     = static_cast<int32_t>(status);
            local_job.created_at = NowMs();
            local_job.updated_at = NowMs();
            JobStore::GetInstance().Insert(local_job);
        }

        if (status == JobStatus::JOB_SUCCESS)
        {
            std::lock_guard<std::mutex> lock(MergeMutex());
            if (MergingJobs().count(job_id))
            {
                LOG_INFO("ResultCollectorService: merge for job=%s already in progress "
                         "or completed, skipping (fix #7)", job_id.c_str());
                goto skip_merge;
            }
            MergingJobs().insert(job_id);

            auto shards = ShardStore::GetInstance().ListByJob(job_id);

            std::sort(shards.begin(), shards.end(),
                      [](const ShardRecord& a, const ShardRecord& b) {
                          return a.shard_index < b.shard_index;
                      });

            std::vector<std::string> merge_inputs;
            for (const auto& s : shards)
            {
                if (!s.output_path.empty())
                    merge_inputs.push_back(s.output_path);
            }

            if (!merge_inputs.empty() && job_opt.has_value())
            {
                std::string output_dir = job_opt->output_path;
                if (output_dir.empty() && !merge_inputs.empty())
                {
                    const auto& first = merge_inputs[0];
                    size_t pos = first.find_last_of('/');
                    if (pos != std::string::npos)
                        output_dir = first.substr(0, pos);
                }
                if (output_dir.empty())
                {
                    output_dir = MprpcApplication::GetConfig().Load("ffmpeg_work_dir");
                    if (output_dir.empty()) output_dir = "/tmp/transcode_worker";
                }
                std::string merged_output = output_dir + "/" + job_id + "_merged.mp4";
                LOG_INFO("ResultCollectorService: merging %zu shards for job=%s → %s",
                         merge_inputs.size(), job_id.c_str(), merged_output.c_str());

                auto merge_result = FfmpegExecutor::Merge(merge_inputs, merged_output);
                if (merge_result.success)
                {
                    LOG_INFO("ResultCollectorService: merge SUCCESS for job=%s, output=%s "
                             "(elapsed=%lldms)",
                             job_id.c_str(), merged_output.c_str(),
                             (long long)merge_result.elapsed_ms);

                    for (const auto& path : merge_inputs)
                    {
                        if (std::remove(path.c_str()) == 0)
                            LOG_DEBUG("ResultCollectorService: removed shard file %s", path.c_str());
                        else
                            LOG_WARN("ResultCollectorService: failed to remove shard file %s: %s",
                                     path.c_str(), std::strerror(errno));
                    }
                }
                else
                {
                    MergingJobs().erase(job_id);
                    LOG_ERROR("ResultCollectorService: merge FAILED for job=%s: %s "
                              "(will retry via TerminalSweepLoop)",
                              job_id.c_str(), merge_result.error_msg.c_str());
                    return; 
                }
            }
            else
            {
                LOG_WARN("ResultCollectorService: no output paths to merge for job=%s",
                         job_id.c_str());
            }
        }
        skip_merge: ;
    }
};

// TerminalSweepLoop — 周期终态扫描，兜底轮询所有 job 是否已完成
void ResultCollectorServiceImpl::TerminalSweepLoop(std::atomic<bool>& stop_flag)
{
    constexpr int64_t kSweepIntervalMs = 15000;  // 每 15 秒扫描一次

    LOG_INFO("TerminalSweepLoop thread started, interval=%lldms",
             (long long)kSweepIntervalMs);

    while (!stop_flag)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(kSweepIntervalMs));
        if (stop_flag) break;

        auto all_jobs = JobStore::GetInstance().ListAll();
        int checked = 0, resolved = 0;

        for (const auto& job : all_jobs)
        {
            int st = job.status;
            // 只检查非终态 job（PENDING / SCHEDULING / RUNNING）
            if (st == static_cast<int32_t>(JobStatus::JOB_SUCCESS)
                || st == static_cast<int32_t>(JobStatus::JOB_FAILED)
                || st == static_cast<int32_t>(JobStatus::JOB_CANCELED))
                continue;

            // 检查该 job 的所有 shard 是否都处于终态
            auto shards = ShardStore::GetInstance().ListByJob(job.job_id);
            if (shards.empty()) continue;

            bool all_terminal = true;
            int success_count = 0, failed_count = 0;
            for (const auto& s : shards)
            {
                int sst = s.status;
                if (sst == static_cast<int32_t>(ShardStatus::SHARD_SUCCESS))
                    ++success_count;
                else if (sst == static_cast<int32_t>(ShardStatus::SHARD_FAILED)
                      || sst == static_cast<int32_t>(ShardStatus::SHARD_CANCELED))
                    ++failed_count;
                else
                    all_terminal = false;
            }

            ++checked;
            if (all_terminal && (success_count > 0 || failed_count > 0))
            {
                LOG_INFO("TerminalSweepLoop: job=%s has %d success + %d failed shards "
                         "all terminal, checking job done",
                         job.job_id.c_str(), success_count, failed_count);

                // 调用完整 CheckJobDone：终态判定 + Merge 产物
                if (CheckJobDone(job.job_id))
                    ++resolved;
            }
        }

        if (checked > 0 || resolved > 0)
            LOG_INFO("TerminalSweepLoop: checked %d jobs, resolved %d", checked, resolved);
    }

    LOG_INFO("TerminalSweepLoop thread stopped");
}


// main — 服务入口

int main(int argc, char** argv)
{
#ifndef NDEBUG
    wevix_muduo::AsyncLogger::GetInstance().init(
        "./program_log", wevix_muduo::LogLevel::DEBUG, true);
#else
    wevix_muduo::AsyncLogger::GetInstance().init(
        "./program_log", wevix_muduo::LogLevel::INFO, false);
#endif

    if (!MprpcApplication::Init(argc, argv))
    {
        LOG_ERROR("MprpcApplication init failed");
        wevix_muduo::AsyncLogger::GetInstance().stop();
        return EXIT_FAILURE;
    }

    if (!MysqlPool::GetInstance().Init())
    {
        LOG_ERROR("MysqlPool init failed");
        wevix_muduo::AsyncLogger::GetInstance().stop();
        return EXIT_FAILURE;
    }

    RpcProvider provider;
    provider.NotifyService(new ResultCollectorServiceImpl());

    // 启动终态扫描后台线程（阶段 8 #10 修复：RC 重启后/JobService 不可用时的兜底）
    std::atomic<bool> stop_flag{false};
    std::thread sweep_thread(ResultCollectorServiceImpl::TerminalSweepLoop,
                             std::ref(stop_flag));

    if (!provider.Run())
    {
        LOG_ERROR("ResultCollectorService start failed");
        stop_flag = true;
        if (sweep_thread.joinable()) sweep_thread.join();
        wevix_muduo::AsyncLogger::GetInstance().stop();
        return EXIT_FAILURE;
    }

    stop_flag = true;
    if (sweep_thread.joinable()) sweep_thread.join();
    wevix_muduo::AsyncLogger::GetInstance().stop();
    return 0;
}
