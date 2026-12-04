/************************************************************************
Modifications Copyright 2017-2019 eBay Inc.
Author/Developer(s): Jung-Sang Ahn

Original Copyright:
See URL: https://github.com/datatechnology/cornerstone

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#ifndef _PEER_HXX_
#define _PEER_HXX_

#include "context.hxx"
#include "delayed_task_scheduler.hxx"
#include "internal_timer.hxx"
#include "timer_task.hxx"
#include "rpc_cli_factory.hxx"
#include "read_index_timing.hxx"
#include "matched_idx_update.hxx"
#include "snapshot_sync_ctx.hxx"
#include "srv_config.hxx"

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <vector>

namespace nuraft {

class snapshot;
class peer {
public:
    peer( ptr<srv_config>& config,
          const context& ctx,
          timer_task<int32>::executor& hb_exec,
          ptr<logger>& logger )
        : config_(config)
        , scheduler_(ctx.scheduler_)
        , rpc_factory_(ctx.rpc_cli_factory_)
        , rpc_(rpc_factory_->create_client(config->get_endpoint()))
        , current_hb_interval_( ctx.get_params()->heart_beat_interval_ )
        , hb_interval_( ctx.get_params()->heart_beat_interval_ )
        , rpc_backoff_( ctx.get_params()->rpc_failure_backoff_ )
        , max_hb_interval_( ctx.get_params()->max_hb_interval() )
        , next_log_idx_(0)
        , last_accepted_log_idx_(0)
        , next_batch_size_hint_in_bytes_(0)
        , wal_read_backpressure_until_us_(0)
        , matched_idx_(0)
        , last_ack_term_(0)
        , pending_read_index_probe_generation_(0)
        , last_read_index_probe_generation_(0)
        , busy_flag_(false)
        , pending_commit_flag_(false)
        , hb_enabled_(false)
        , hb_task_( cs_new< timer_task<int32>,
                            timer_task<int32>::executor&,
                            int32 >
                          ( hb_exec, config->get_id(),
                            timer_task_type::heartbeat_timer ) )
        , snp_sync_ctx_(nullptr)
        , lock_()
        , long_pause_warnings_(0)
        , network_recoveries_(0)
        , manual_free_(false)
        , rpc_errs_(0)
        , stale_rpc_responses_(0)
        , last_sent_idx_(0)
        , cnt_not_applied_(0)
        , leave_requested_(false)
        , hb_cnt_since_leave_(0)
        , stepping_down_(false)
        , reconn_scheduled_(false)
        , reconn_backoff_(0)
        , suppress_following_error_(false)
        , abandoned_(false)
        , lost_by_leader_(false)
        , rsv_msg_(nullptr)
        , rsv_msg_handler_(nullptr)
        , last_streamed_log_idx_(0)
        , bytes_in_flight_(0)
        , l_(logger)
    {
        reset_ls_timer();
        reset_resp_timer();
        reset_active_timer();
    }

    __nocopy__(peer);

public:
    int32 get_id() const {
        return config_->get_id();
    }

    const std::string& get_endpoint() const {
        return config_->get_endpoint();
    }

    bool is_learner() const {
        return config_->is_learner();
    }

    bool is_new_joiner() const {
        return config_->is_new_joiner();
    }

    const srv_config& get_config() {
        return *config_;
    }

    void set_config(ptr<srv_config> new_config) {
        config_ = new_config;
    }

    ptr<delayed_task>& get_hb_task() {
        return hb_task_;
    }

    std::mutex& get_lock() {
        return lock_;
    }

    int32 get_current_hb_interval() const {
        return current_hb_interval_;
    }

    bool make_busy() {
        bool f = false;
        return busy_flag_.compare_exchange_strong(f, true);
    }

    bool is_busy() {
        return busy_flag_;
    }

    bool mark_heartbeat_side_channel_used() {
        return !heartbeat_side_channel_used_.exchange(true,
                                                       std::memory_order_relaxed);
    }

    bool mark_heartbeat_side_channel_failure_logged() {
        return !heartbeat_side_channel_failure_logged_.exchange(
            true, std::memory_order_relaxed);
    }

    void set_free() {
        busy_flag_.store(false);
    }

    bool is_hb_enabled() const {
        return hb_enabled_;
    }

    void enable_hb(bool enable) {
        if (abandoned_) return;

        hb_enabled_ = enable;
        if (!enable) {
            scheduler_->cancel(hb_task_);
        }
    }

    ulong get_next_log_idx() const {
        return next_log_idx_;
    }

    void set_next_log_idx(ulong idx) {
        next_log_idx_ = idx;
    }

    uint64_t get_last_accepted_log_idx() const {
        return last_accepted_log_idx_;
    }

    void set_last_accepted_log_idx(uint64_t to) {
        last_accepted_log_idx_ = to;
    }

    int64 get_next_batch_size_hint_in_bytes() const {
        return next_batch_size_hint_in_bytes_;
    }

    void set_next_batch_size_hint_in_bytes(int64 batch_size) {
        next_batch_size_hint_in_bytes_ = batch_size;
    }

    void mark_wal_read_backpressure(int64 duration_us) {
        const auto now_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count());
        const auto bounded_duration_us = duration_us > 0 ? duration_us : 0;
        wal_read_backpressure_until_us_.store(
            now_us + static_cast<uint64_t>(bounded_duration_us),
            std::memory_order_release);
    }

    bool wal_read_backpressured() const {
        const auto now_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count());
        return now_us <
               wal_read_backpressure_until_us_.load(std::memory_order_acquire);
    }

    void clear_wal_read_backpressure() {
        wal_read_backpressure_until_us_.store(0, std::memory_order_release);
    }

    ulong get_matched_idx() const {
        return matched_idx_;
    }

    void set_matched_idx(ulong idx) {
        matched_idx_ = idx;
    }

    void record_matched_idx_update(const matched_idx_update& update) {
        matched_idx_updates_[matched_idx_update_next_] = update;
        matched_idx_update_next_ =
            (matched_idx_update_next_ + 1) % matched_idx_updates_.size();
        if (matched_idx_update_count_ < matched_idx_updates_.size())
            ++matched_idx_update_count_;
        if (update.rpc_reconnect_reset_) {
            last_rpc_reconnect_reset_ = update;
            has_rpc_reconnect_reset_ = true;
        }
    }

    std::vector<matched_idx_update> get_matched_idx_update_history() const {
        std::vector<matched_idx_update> history;
        history.reserve(matched_idx_update_count_);
        const size_t first =
            (matched_idx_update_next_ + matched_idx_updates_.size() -
             matched_idx_update_count_) % matched_idx_updates_.size();
        for (size_t i = 0; i < matched_idx_update_count_; ++i)
            history.push_back(
                matched_idx_updates_[(first + i) % matched_idx_updates_.size()]);
        return history;
    }

    bool has_rpc_reconnect_reset() const {
        return has_rpc_reconnect_reset_;
    }

    matched_idx_update get_last_rpc_reconnect_reset() const {
        return last_rpc_reconnect_reset_;
    }

    ulong get_last_ack_term() const {
        return last_ack_term_;
    }

    void set_last_ack_term(ulong term) {
        last_ack_term_ = term;
    }

    // All accesses are protected by raft_server::lock_.
    uint64_t get_pending_read_index_probe_generation() const {
        return pending_read_index_probe_generation_;
    }

    uint64_t get_last_read_index_probe_generation() const {
        return last_read_index_probe_generation_;
    }

    uint64_t get_last_read_index_probe_attempted_generation() const {
        return last_read_index_probe_attempted_generation_;
    }

    void set_pending_read_index_probe_generation(uint64_t generation) {
        if (generation > pending_read_index_probe_generation_)
            pending_read_index_probe_generation_ = generation;
    }

    void acknowledge_read_index_probe_generation(uint64_t generation) {
        if (generation > last_read_index_probe_generation_)
            last_read_index_probe_generation_ = generation;
        if (generation > last_read_index_probe_attempted_generation_)
            last_read_index_probe_attempted_generation_ = generation;
        if (pending_read_index_probe_generation_ <= generation)
            pending_read_index_probe_generation_ = 0;
    }

    uint64_t begin_read_index_probe() {
        if (pending_read_index_probe_generation_ <=
            last_read_index_probe_attempted_generation_)
            return 0;
        last_read_index_probe_attempted_generation_ =
            pending_read_index_probe_generation_;
        return pending_read_index_probe_generation_;
    }

    void complete_read_index_probe(uint64_t generation) {
        if (generation > last_read_index_probe_attempted_generation_)
            last_read_index_probe_attempted_generation_ = generation;
        if (pending_read_index_probe_generation_ <= generation)
            pending_read_index_probe_generation_ = 0;
    }

    uint64_t read_index_rpc_pool_saturations() const {
        return read_index_rpc_pool_saturations_.load(
            std::memory_order_relaxed);
    }

    void record_read_index_dispatch_failure() {
        read_index_dispatch_failures_.fetch_add(1, std::memory_order_relaxed);
    }

    void record_read_index_rpc_result(
        uint64_t generation, uint64_t term, uint64_t outcome,
        uint64_t elapsed_us);

    read_index_rpc_timing_snapshot get_read_index_rpc_timing_snapshot() const;

    void record_append_rpc_rtt(uint64_t elapsed_us) {
        append_rpc_rtt_.record(elapsed_us);
    }
    void record_inbound_append_lock_wait(uint64_t elapsed_us) {
        inbound_append_lock_wait_.record(elapsed_us);
    }
    void record_inbound_append_lock_hold(uint64_t elapsed_us) {
        inbound_append_lock_hold_.record(elapsed_us);
    }
    void record_inbound_append_handler(uint64_t elapsed_us) {
        inbound_append_handler_.record(elapsed_us);
    }
    void record_inbound_append_log_work(uint64_t elapsed_us) {
        inbound_append_log_work_.record(elapsed_us);
    }
    void record_inbound_append_durable_wait(uint64_t elapsed_us) {
        inbound_append_durable_wait_.record(elapsed_us);
    }
    void record_inbound_append_commit(uint64_t elapsed_us) {
        inbound_append_commit_.record(elapsed_us);
    }
    void record_inbound_batch_lock_wait(uint64_t elapsed_us) {
        inbound_batch_lock_wait_.record(elapsed_us);
    }
    void record_inbound_batch(uint64_t handler_us,
                              uint64_t log_work_us,
                              uint64_t durable_wait_us,
                              uint64_t commit_us,
                              uint64_t entries) {
        inbound_batch_handler_.record(handler_us);
        inbound_batch_log_work_.record(log_work_us);
        inbound_batch_durable_wait_.record(durable_wait_us);
        inbound_batch_commit_.record(commit_us);
        inbound_batch_entries_.fetch_add(entries, std::memory_order_relaxed);
    }
    void record_raft_response_lock_wait(uint64_t elapsed_us) {
        raft_response_lock_wait_.record(elapsed_us);
    }
    void record_heartbeat_timer_lock_wait(uint64_t elapsed_us) {
        heartbeat_timer_lock_wait_.record(elapsed_us);
    }
    void record_heartbeat_side_channel_lock_wait(uint64_t elapsed_us) {
        heartbeat_side_channel_lock_wait_.record(elapsed_us);
    }
    void record_election_timer_lock_wait(uint64_t elapsed_us) {
        election_timer_lock_wait_.record(elapsed_us);
    }
    void record_liveness_lock_hold(uint64_t elapsed_us) {
        liveness_lock_hold_.record(elapsed_us);
    }
    void record_heartbeat_side_channel_sent() {
        heartbeat_side_channel_sent_.fetch_add(1, std::memory_order_relaxed);
    }
    void record_heartbeat_side_channel_accepted() {
        heartbeat_side_channel_accepted_.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
    void record_heartbeat_side_channel_failed() {
        heartbeat_side_channel_failed_.fetch_add(1,
                                                 std::memory_order_relaxed);
    }
    peer_liveness_timing_snapshot get_peer_liveness_timing_snapshot() const {
        peer_liveness_timing_snapshot result;
        result.append_rpc_rtt = append_rpc_rtt_.snapshot();
        result.inbound_append_lock_wait =
            inbound_append_lock_wait_.snapshot();
        result.inbound_append_lock_hold =
            inbound_append_lock_hold_.snapshot();
        result.inbound_append_handler = inbound_append_handler_.snapshot();
        result.inbound_append_log_work = inbound_append_log_work_.snapshot();
        result.inbound_append_durable_wait =
            inbound_append_durable_wait_.snapshot();
        result.inbound_append_commit = inbound_append_commit_.snapshot();
        result.raft_response_lock_wait = raft_response_lock_wait_.snapshot();
        result.heartbeat_timer_lock_wait =
            heartbeat_timer_lock_wait_.snapshot();
        result.heartbeat_side_channel_rtt =
            heartbeat_side_channel_rtt_.snapshot();
        result.heartbeat_side_channel_lock_wait =
            heartbeat_side_channel_lock_wait_.snapshot();
        result.election_timer_lock_wait = election_timer_lock_wait_.snapshot();
        result.liveness_lock_hold = liveness_lock_hold_.snapshot();
        result.heartbeat_side_channel_sent =
            heartbeat_side_channel_sent_.load(std::memory_order_relaxed);
        result.heartbeat_side_channel_accepted =
            heartbeat_side_channel_accepted_.load(std::memory_order_relaxed);
        result.heartbeat_side_channel_failed =
            heartbeat_side_channel_failed_.load(std::memory_order_relaxed);
        result.inbound_batch_lock_wait = inbound_batch_lock_wait_.snapshot();
        result.inbound_batch_handler = inbound_batch_handler_.snapshot();
        result.inbound_batch_log_work = inbound_batch_log_work_.snapshot();
        result.inbound_batch_durable_wait =
            inbound_batch_durable_wait_.snapshot();
        result.inbound_batch_commit = inbound_batch_commit_.snapshot();
        result.inbound_batch_entries =
            inbound_batch_entries_.load(std::memory_order_relaxed);
        return result;
    }

    void set_pending_commit() {
        pending_commit_flag_.store(true);
    }

    bool clear_pending_commit() {
        bool t = true;
        return pending_commit_flag_.compare_exchange_strong(t, false);
    }

    void set_snapshot_in_sync(const ptr<snapshot>& s,
                              ulong timeout_ms = 10 * 1000) {
        std::lock_guard<std::mutex> l(snp_sync_ctx_lock_);
        if (s == nilptr) {
            snp_sync_ctx_.reset();
        }
        else {
            snp_sync_ctx_ = cs_new<snapshot_sync_ctx>(s, get_id(), timeout_ms);
        }
    }

    ptr<snapshot_sync_ctx> get_snapshot_sync_ctx() const {
        std::lock_guard<std::mutex> l(snp_sync_ctx_lock_);
        return snp_sync_ctx_;
    }

    void slow_down_hb() {
        current_hb_interval_ =
            std::min(max_hb_interval_, current_hb_interval_ + rpc_backoff_);
    }

    void resume_hb_speed() {
        current_hb_interval_ = hb_interval_;
    }

    void set_hb_interval(int32 new_interval) {
        hb_interval_ = new_interval;
    }

    bool send_req(ptr<peer> myself,
                  ptr<req_msg>& req,
                  rpc_handler& handler,
                  bool streaming = false,
                  bool read_index_channel = false,
                  uint64_t send_timeout_ms = 0,
                  bool read_index_timing = false,
                  bool heartbeat_side_channel = false);

    void shutdown();

    // Time that sent the last request.
    void reset_ls_timer()       { last_sent_timer_.reset(); }
    uint64_t get_ls_timer_us()  { return last_sent_timer_.get_us(); }

    // Time that got last successful response.
    void reset_resp_timer()         { last_resp_timer_.reset(); }
    uint64_t get_resp_timer_us()    { return last_resp_timer_.get_us(); }

    // Time of the last network activity from peer (including failure).
    void reset_active_timer()       { last_active_timer_.reset(); }
    uint64_t get_active_timer_us()  { return last_active_timer_.get_us(); }

    void reset_long_pause_warnings()    { long_pause_warnings_ = 0; }
    void inc_long_pause_warnings()      { long_pause_warnings_.fetch_add(1); }
    int32 get_long_puase_warnings()     { return long_pause_warnings_; }

    void reset_recovery_cnt()       { network_recoveries_ = 0; }
    void inc_recovery_cnt()         { network_recoveries_.fetch_add(1); }
    int32 get_recovery_cnt() const  { return network_recoveries_; }

    void reset_manual_free()    { manual_free_ = false; }
    void set_manual_free()      { manual_free_ = true; }
    bool is_manual_free()       { return manual_free_; }

    bool recreate_rpc(ptr<srv_config>& config,
                      context& ctx);

    void reset_rpc_errs()   { rpc_errs_ = 0; }
    void inc_rpc_errs()     { rpc_errs_.fetch_add(1); }
    int32 get_rpc_errs()    { return rpc_errs_; }

    void reset_stale_rpc_responses()    { stale_rpc_responses_ = 0; }
    int32_t inc_stale_rpc_responses()   { return stale_rpc_responses_.fetch_add(1); }
    int32_t get_stale_rpc_responses()   { return stale_rpc_responses_; }

    void set_last_sent_idx(ulong to)    { last_sent_idx_ = to; }
    ulong get_last_sent_idx() const     { return last_sent_idx_.load(); }

    void reset_cnt_not_applied()        { cnt_not_applied_ = 0; }
    int32 inc_cnt_not_applied()         { cnt_not_applied_++;
                                          return cnt_not_applied_; }
    int32 get_cnt_not_applied() const   { return cnt_not_applied_; }

    void step_down()                { stepping_down_ = true; }
    bool is_stepping_down() const   { return stepping_down_.load(); }

    void set_leave_flag()           { leave_requested_= true; }
    bool is_leave_flag_set() const  { return leave_requested_.load(); }

    void inc_hb_cnt_since_leave()           { hb_cnt_since_leave_.fetch_add(1); }
    int32 get_hb_cnt_since_leave() const    { return hb_cnt_since_leave_; }

    void schedule_reconnection() {
        reconn_timer_.set_duration_sec(3);
        reconn_timer_.reset();
        reconn_scheduled_ = true;
    }
    void clear_reconnection()   { reconn_scheduled_ = false; }
    bool need_to_reconnect() {
        if (abandoned_) return false;

        if (reconn_scheduled_ && reconn_timer_.timeout()) {
            return true;
        }
        {   std::lock_guard<std::mutex> l(rpc_protector_);
            if (!rpc_.get()) {
                return true;
            }
        }
        return false;
    }

    void set_suppress_following_error() { suppress_following_error_ = true; }
    bool need_to_suppress_error() {
        bool exp = true, desired = false;
        return suppress_following_error_.compare_exchange_strong(exp, desired);
    }

    void set_rsv_msg(const ptr<req_msg>& m, const rpc_handler& h) {
        rsv_msg_ = m;
        rsv_msg_handler_ = h;
    }

    ptr<req_msg> get_rsv_msg() const { return rsv_msg_; }
    rpc_handler get_rsv_msg_handler() const { return rsv_msg_handler_; }

    ulong get_last_streamed_log_idx() {
        return last_streamed_log_idx_.load();
    }

    void set_last_streamed_log_idx(ulong expected, ulong idx) {
        last_streamed_log_idx_.compare_exchange_strong(expected, idx);
    }

    void reset_stream() {
        last_streamed_log_idx_.store(0);
    }

    int64_t get_bytes_in_flight() {
        return bytes_in_flight_.load();
    }

    void bytes_in_flight_add(size_t req_size_bytes) {
        bytes_in_flight_.fetch_add(req_size_bytes);
    }

    void bytes_in_flight_sub(size_t req_size_bytes) {
        bytes_in_flight_.fetch_sub(req_size_bytes);
        assert(bytes_in_flight_ >= 0);
    }

    void reset_bytes_in_flight() {
        bytes_in_flight_.store(0);
    }

    void try_set_free(msg_type type, bool streaming);

    bool is_lost() const { return lost_by_leader_; }
    void set_lost() { lost_by_leader_ = true; }
    void set_recovered() { lost_by_leader_ = false; }

private:
    void handle_rpc_result(ptr<peer> myself,
                           ptr<rpc_client> my_rpc_client,
                           size_t read_index_slot,
                           ptr<req_msg>& req,
                           ptr<rpc_result>& pending_result,
                           bool streaming,
                           bool read_index_channel,
                           bool heartbeat_side_channel,
                           size_t req_size_bytes,
                           bool read_index_timing,
                           std::chrono::steady_clock::time_point sent_at,
                           ptr<resp_msg>& resp,
                           ptr<rpc_exception>& err);

    /**
     * Information (config) of this server.
     */
    ptr<srv_config> config_;

    /**
     * Heartbeat scheduler for this server.
     */
    ptr<delayed_task_scheduler> scheduler_;

    /** Factory retained to recreate the isolated ReadIndex transport. */
    ptr<rpc_client_factory> rpc_factory_;

    /**
     * RPC client to this server.
     */
    ptr<rpc_client> rpc_;

    /** Dedicated sockets for ReadIndex probes so they do not queue behind log replication. */
    struct read_index_rpc_slot {
        ptr<rpc_client> rpc;
        bool busy{false};
    };

    // asio_rpc_client supports one request per connection. Allocate lazily so
    // concurrent strong reads do not serialize behind one socket. Keep this
    // above the 128-client strong-read benchmark with burst headroom; pool
    // saturation sends the read back to the periodic replication path.
    static constexpr size_t max_read_index_rpc_slots_ = 256;
    std::vector<read_index_rpc_slot> rpc_read_index_pool_;
    /** One outstanding heartbeat probe socket, isolated from both RPC paths. */
    ptr<rpc_client> rpc_heartbeat_side_channel_;
    bool heartbeat_side_channel_busy_{false};
    std::atomic<bool> heartbeat_side_channel_used_{false};
    std::atomic<bool> heartbeat_side_channel_failure_logged_{false};
    std::atomic<uint64_t> read_index_rpc_pool_saturations_{0};
    std::atomic<uint64_t> read_index_dispatch_failures_{0};
    std::atomic<uint64_t> read_index_rpc_callbacks_{0};
    std::atomic<uint64_t> read_index_rpc_accepted_{0};
    std::atomic<uint64_t> read_index_rpc_rejected_{0};
    std::atomic<uint64_t> read_index_rpc_errors_{0};
    std::atomic<uint64_t> read_index_rpc_callback_generation_{0};
    std::atomic<uint64_t> read_index_rpc_callback_term_{0};
    std::atomic<uint64_t> read_index_rpc_callback_outcome_{0};
    std::atomic<uint64_t> read_index_rpc_rtt_samples_{0};
    std::atomic<uint64_t> read_index_rpc_rtt_sum_us_{0};
    std::atomic<uint64_t> read_index_rpc_rtt_last_us_{0};
    std::atomic<uint64_t> read_index_rpc_rtt_max_us_{0};
    std::atomic<uint64_t> read_index_rpc_accepted_rtt_samples_{0};
    std::atomic<uint64_t> read_index_rpc_accepted_rtt_sum_us_{0};
    std::atomic<uint64_t> read_index_rpc_accepted_rtt_last_us_{0};
    std::atomic<uint64_t> read_index_rpc_accepted_rtt_max_us_{0};
    std::array<std::atomic<uint64_t>, 10> read_index_rpc_accepted_rtt_buckets_{};

    /** Guards `rpc_` and the ReadIndex RPC pool. */
    std::mutex rpc_protector_;

    /**
     * Current heartbeat interval after adding back-off.
     */
    std::atomic<int32> current_hb_interval_;

    /**
     * Original heartbeat interval.
     */
    int32 hb_interval_;

    /**
     * RPC backoff.
     */
    int32 rpc_backoff_;

    /**
     * Upper limit of heartbeat interval.
     */
    int32 max_hb_interval_;

    /**
     * Next log index of this server.
     */
    std::atomic<ulong> next_log_idx_;

    /**
     * The last log index accepted by this server.
     */
    std::atomic<uint64_t> last_accepted_log_idx_;

    /**
     * Hint of the next log batch size in bytes.
     */
    std::atomic<int64> next_batch_size_hint_in_bytes_;

    /** Temporary retry cooldown after the log store cannot reserve a bounded
     *  AppendEntries payload read. Empty heartbeat requests remain allowed. */
    std::atomic<uint64_t> wal_read_backpressure_until_us_;

    /**
     * The last log index whose term matches up with the leader.
     */
    ulong matched_idx_;

    /** Recent cursor updates, copied into peer_info only for diagnostics. */
    static constexpr size_t matched_idx_update_history_size_ = 8;
    std::array<matched_idx_update, matched_idx_update_history_size_>
        matched_idx_updates_{};
    size_t matched_idx_update_next_{0};
    size_t matched_idx_update_count_{0};
    matched_idx_update last_rpc_reconnect_reset_{};
    bool has_rpc_reconnect_reset_{false};

    /**
     * The Leader term in which an accepted AppendEntries response last
     * confirmed at least `matched_idx_`. A ReadIndex heartbeat can confirm the
     * existing prefix without advancing the replication cursor. Zero after
     * (re)connect or before any accepted response. A caller may treat the
     * matched prefix as current-term evidence only while this field equals its
     * own current term.
     */
    ulong last_ack_term_;

    /** Latest ReadIndex probe requested and acknowledged for this peer. */
    uint64_t pending_read_index_probe_generation_;
    uint64_t last_read_index_probe_generation_;
    uint64_t last_read_index_probe_attempted_generation_{0};

    /**
     * `true` if we sent message to this server and waiting for
     * the response.
     */
    std::atomic<bool> busy_flag_;

    /**
     * `true` if we need to send follow-up request immediately
     * for commiting logs.
     */
    std::atomic<bool> pending_commit_flag_;

    /**
     * `true` if heartbeat is enabled.
     */
    bool hb_enabled_;

    /**
     * Heartbeat task.
     */
    ptr<delayed_task> hb_task_;

    /**
     * Snapshot context if snapshot transmission is in progress.
     */
    ptr<snapshot_sync_ctx> snp_sync_ctx_;

    /**
     * Lock for `snp_sync_ctx_`.
     */
    mutable std::mutex snp_sync_ctx_lock_;

    /**
     * Lock for this peer.
     */
    std::mutex lock_;

    // --- For tracking long pause ---
    /**
     * Timestamp when the last request was sent.
     */
    timer_helper last_sent_timer_;

    /**
     * Timestamp when the last (successful) response was received.
     */
    timer_helper last_resp_timer_;

    /**
     * Timestamp when the last active network activity was detected.
     */
    timer_helper last_active_timer_;

    /**
     * Counter of long pause warnings.
     */
    std::atomic<int32> long_pause_warnings_;

    /**
     * Counter of recoveries after long pause.
     */
    std::atomic<int32> network_recoveries_;

    /**
     * `true` if user manually clear the `busy_flag_` before
     * getting response from this server.
     */
    std::atomic<bool> manual_free_;

    /**
     * For tracking RPC error.
     */
    std::atomic<int32> rpc_errs_;

    /**
     * For tracking stale RPC responses from the old client.
     */
    std::atomic<int32> stale_rpc_responses_;

    /**
     * Start log index of the last sent append entries request.
     */
    std::atomic<ulong> last_sent_idx_;

    /**
     * Number of count where start log index is the same as previous.
     */
    std::atomic<int32> cnt_not_applied_;

    /**
     * `true` if leave request has been sent to this peer.
     */
    std::atomic<bool> leave_requested_;

    /**
     * Number of HB timeout after leave requested.
     */
    std::atomic<int32> hb_cnt_since_leave_;

    /**
     * `true` if this peer responded to leave request so that
     * will be removed from cluster soon.
     * To avoid HB timer trying to do something with this peer.
     */
    std::atomic<bool> stepping_down_;

    /**
     * For re-connection.
     */
    std::atomic<bool> reconn_scheduled_;

    /**
     * Back-off timer to avoid superfluous reconnection.
     */
    timer_helper reconn_timer_;

    /**
     * For exp backoff of reconnection.
     */
    timer_helper reconn_backoff_;

    /**
     * If `true`, we will lower the log level of the RPC error
     * from this server.
     */
    std::atomic<bool> suppress_following_error_;

    /**
     * if `true`, this peer is removed and shut down.
     * All operations on this peer should be rejected.
     */
    std::atomic<bool> abandoned_;

    /**
     * If `true`, this peer is considered unresponsive
     * and treated as if it has been lost.
     */
    std::atomic<bool> lost_by_leader_;

    /**
     * Reserved message that should be sent next time.
     */
    ptr<req_msg> rsv_msg_;

    /**
     * Handler for reserved message.
     */
    rpc_handler rsv_msg_handler_;

    /**
     * Last log index sent in stream mode.
     */
    std::atomic<ulong> last_streamed_log_idx_;

    /**
     * Current bytes of in-flight append entry requests.
     */
    std::atomic<int64_t> bytes_in_flight_;

    /**
     * Logger instance.
     */
    ptr<logger> l_;

    // Cumulative, per-peer timing used to distinguish transport delay from
    // waits for NuRaft's main lock on the liveness path.
    atomic_timing_stats append_rpc_rtt_;
    atomic_timing_stats inbound_append_lock_wait_;
    atomic_timing_stats inbound_append_lock_hold_;
    atomic_timing_stats inbound_append_handler_;
    atomic_timing_stats inbound_append_log_work_;
    atomic_timing_stats inbound_append_durable_wait_;
    atomic_timing_stats inbound_append_commit_;
    atomic_timing_stats raft_response_lock_wait_;
    atomic_timing_stats heartbeat_timer_lock_wait_;
    atomic_timing_stats heartbeat_side_channel_rtt_;
    atomic_timing_stats heartbeat_side_channel_lock_wait_;
    atomic_timing_stats election_timer_lock_wait_;
    atomic_timing_stats liveness_lock_hold_;
    std::atomic<uint64_t> heartbeat_side_channel_sent_{0};
    std::atomic<uint64_t> heartbeat_side_channel_accepted_{0};
    std::atomic<uint64_t> heartbeat_side_channel_failed_{0};
    atomic_timing_stats inbound_batch_lock_wait_;
    atomic_timing_stats inbound_batch_handler_;
    atomic_timing_stats inbound_batch_log_work_;
    atomic_timing_stats inbound_batch_durable_wait_;
    atomic_timing_stats inbound_batch_commit_;
    std::atomic<uint64_t> inbound_batch_entries_{0};
};

/** Records how long a liveness-path caller held the shared Raft mutex. */
class peer_liveness_lock_hold_scope {
public:
    explicit peer_liveness_lock_hold_scope(ptr<peer> peer_ptr)
        : peer_(peer_ptr), started_at_(std::chrono::steady_clock::now()) {}

    ~peer_liveness_lock_hold_scope() {
        if (!peer_) return;
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started_at_).count();
        peer_->record_liveness_lock_hold(static_cast<uint64_t>(elapsed));
    }

private:
    ptr<peer> peer_;
    std::chrono::steady_clock::time_point started_at_;
};

}

#endif //_PEER_HXX_
