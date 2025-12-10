#pragma once

#include <atomic>
#include <mutex>
#include <chrono>
#include <thread>
#include <ctime>
#include <algorithm>
#include <thread>
#include <memory>
#include <stdarg.h>
#include <unistd.h>
#include <filesystem>
#include <random>
#include <cstring>

#include "rsm/state_machine.h"
#include "rsm/raft/log.h"
#include "rsm/raft/protocol.h"
#include "utils/thread_pool.h"
#include "librpc/server.h"
#include "librpc/client.h"
#include "block/manager.h"

namespace chfs {

enum class RaftRole {
    Follower,
    Candidate,
    Leader
};

struct RaftNodeConfig {
    int node_id;
    uint16_t port;
    std::string ip_address;
};

template <typename StateMachine, typename Command>
class RaftNode {

#define RAFT_LOG(fmt, args...)                                                                                   \
    do {                                                                                                         \
        auto now =                                                                                               \
            std::chrono::duration_cast<std::chrono::milliseconds>(                                               \
                std::chrono::system_clock::now().time_since_epoch())                                             \
                .count();                                                                                        \
        char buf[512];                                                                                      \
        sprintf(buf,"[%ld][%s:%d][node %d term %d role %d] " fmt "\n", now, __FILE__, __LINE__, my_id, current_term, role, ##args); \
        thread_pool->enqueue([=]() { std::cerr << buf;} );                                         \
    } while (0);

public:
    RaftNode (int node_id, std::vector<RaftNodeConfig> node_configs);
    ~RaftNode();

    /* interfaces for test */
    void set_network(std::map<int, bool> &network_availablility);
    void set_reliable(bool flag);
    int get_list_state_log_num();
    int rpc_count();
    std::vector<u8> get_snapshot_direct();

private:
    /* 
     * Start the raft node.
     * Please make sure all of the rpc request handlers have been registered before this method.
     */
    auto start() -> int;

    /*
     * Stop the raft node.
     */
    auto stop() -> int;
    
    /* Returns whether this node is the leader, you should also return the current term. */
    auto is_leader() -> std::tuple<bool, int>;

    /* Checks whether the node is stopped */
    auto is_stopped() -> bool;

    /* 
     * Send a new command to the raft nodes.
     * The returned tuple of the method contains three values:
     * 1. bool:  True if this raft node is the leader that successfully appends the log,
     *      false If this node is not the leader.
     * 2. int: Current term.
     * 3. int: Log index.
     */
    auto new_command(std::vector<u8> cmd_data, int cmd_size) -> std::tuple<bool, int, int>;

    /* Save a snapshot of the state machine and compact the log. */
    auto save_snapshot() -> bool;

    /* Get a snapshot of the state machine */
    auto get_snapshot() -> std::vector<u8>;


    /* Internal RPC handlers */
    auto request_vote(RequestVoteArgs arg) -> RequestVoteReply;
    auto append_entries(RpcAppendEntriesArgs arg) -> AppendEntriesReply;
    auto install_snapshot(InstallSnapshotArgs arg) -> InstallSnapshotReply;

    /* RPC helpers */
    void send_request_vote(int target, RequestVoteArgs arg);
    void handle_request_vote_reply(int target, const RequestVoteArgs arg, const RequestVoteReply reply);

    void send_append_entries(int target, AppendEntriesArgs<Command> arg);
    void handle_append_entries_reply(int target, const AppendEntriesArgs<Command> arg, const AppendEntriesReply reply);

    void send_install_snapshot(int target, InstallSnapshotArgs arg);
    void handle_install_snapshot_reply(int target, const InstallSnapshotArgs arg, const InstallSnapshotReply reply);

    /* background workers */
    void run_background_ping();
    void run_background_election();
    void run_background_commit();
    void run_background_apply();

    void persist_state_locked();

    /* Data structures */
    bool network_stat;          /* for test */
    std::vector<bool> network_available; /* per-peer network availability */

    std::mutex mtx;                             /* A big lock to protect the whole data structure. */
    std::mutex clients_mtx;                     /* A lock to protect RpcClient pointers */
    std::unique_ptr<ThreadPool> thread_pool;
    std::unique_ptr<RaftLog<Command>> log_storage;     /* To persist the raft log. */
    std::unique_ptr<StateMachine> state;  /*  The state machine that applies the raft log, e.g. a kv store. */

    std::unique_ptr<RpcServer> rpc_server;      /* RPC server to recieve and handle the RPC requests. */
    std::map<int, std::unique_ptr<RpcClient>> rpc_clients_map;  /* RPC clients of all raft nodes including this node. */
    std::vector<RaftNodeConfig> node_configs;   /* Configuration for all nodes */ 
    int my_id;                                  /* The index of this node in rpc_clients, start from 0. */

    std::atomic_bool stopped;

    RaftRole role;
    int current_term;
    int leader_id;

    std::unique_ptr<std::thread> background_election;
    std::unique_ptr<std::thread> background_ping;
    std::unique_ptr<std::thread> background_commit;
    std::unique_ptr<std::thread> background_apply;

    /* Lab3: Your code here 
       >> Define any variable or helper function that is necessary. */
    int voted_for{-1};
    int commit_index{0};
    int last_applied{0};

    // Part1 timers
    std::chrono::steady_clock::time_point election_deadline;
    std::chrono::milliseconds election_timeout_min{300};
    std::chrono::milliseconds election_timeout_max{600};
    std::chrono::milliseconds heartbeat_period{100};

    // election state
    int election_term_tracking{0};
    int votes_granted{0};

    inline std::chrono::milliseconds rand_timeout() {
        std::uniform_int_distribution<int> dist(election_timeout_min.count(), election_timeout_max.count());
        return std::chrono::milliseconds(dist(rng));
    }

    inline int majority() const { return static_cast<int>(node_configs.size() / 2 + 1); }

    int get_config_idx(int node_id) const {
        for (size_t i = 0; i < node_configs.size(); ++i) {
            if (node_configs[i].node_id == node_id) {
                return static_cast<int>(i);
            }
        }
        return -1;
    }

    std::mt19937 rng;

    /* ===================== Part2: Log replication ===================== */
    struct LogEntry {
        int term{0};
        int index{0};
        std::vector<u8> data; // serialized command
        int cmd_size{0};
    };

    std::vector<LogEntry> log_entries; // log_entries[0] is dummy
    std::vector<int> next_index;
    std::vector<int> match_index;
    int snapshot_index{0};
    int snapshot_term{0};
    std::vector<u8> snapshot_data;

    inline int last_log_index() const {
        if (log_entries.empty()) return snapshot_index;
        return snapshot_index + static_cast<int>(log_entries.size()) - 1;
    }
    inline int last_log_term() const {
        if (log_entries.empty()) return snapshot_term;
        return log_entries.back().term;
    }
    inline int logical_to_physical(int idx) const {
        return idx - snapshot_index;
    }
    inline bool has_log_index(int idx) const {
        int p = logical_to_physical(idx);
        return p >= 0 && p < static_cast<int>(log_entries.size());
    }
    inline LogEntry *log_at(int idx) {
        int p = logical_to_physical(idx);
        if (p < 0 || p >= static_cast<int>(log_entries.size())) return nullptr;
        return &log_entries[p];
    }
    inline int term_at(int idx) const {
        if (idx == snapshot_index) return snapshot_term;
        int p = idx - snapshot_index;
        if (p >= 0 && p < static_cast<int>(log_entries.size())) {
            return log_entries[p].term;
        }
        return 0;
    }

    std::vector<u8> encode_entry(const LogEntry &e) {
        // layout: term(4) | index(4) | cmd_size(4) | data
        std::vector<u8> buf(12 + e.data.size());
        memcpy(buf.data(), &e.term, 4);
        memcpy(buf.data() + 4, &e.index, 4);
        memcpy(buf.data() + 8, &e.cmd_size, 4);
        if (!e.data.empty())
            memcpy(buf.data() + 12, e.data.data(), e.data.size());
        return buf;
    }

    LogEntry decode_entry(const std::vector<u8> &buf) {
        LogEntry e;
        if (buf.size() < 12) return e;
        memcpy(&e.term, buf.data(), 4);
        memcpy(&e.index, buf.data() + 4, 4);
        memcpy(&e.cmd_size, buf.data() + 8, 4);
        if (buf.size() > 12) {
            e.data.resize(buf.size() - 12);
            memcpy(e.data.data(), buf.data() + 12, buf.size() - 12);
        }
        return e;
    }

    void reset_leader_state_locked() {
        int n = node_configs.size();
        next_index.assign(n, last_log_index() + 1);
        match_index.assign(n, 0);
        int my_idx = get_config_idx(my_id);
        if (my_idx >= 0) {
            match_index[my_idx] = last_log_index();
        }
    }

    /* persist_state_locked declaration; definition after class */
};

template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::RaftNode(int node_id, std::vector<RaftNodeConfig> configs):
    network_stat(true),
    node_configs(configs),
    my_id(node_id),
    stopped(true),
    role(RaftRole::Follower),
    current_term(0),
    leader_id(-1)
{
    auto my_config = node_configs[my_id];

    /* launch RPC server */
    rpc_server = std::make_unique<RpcServer>(my_config.ip_address, my_config.port);

    /* Register the RPCs. */
    rpc_server->bind(RAFT_RPC_START_NODE, [this]() { return this->start(); });
    rpc_server->bind(RAFT_RPC_STOP_NODE, [this]() { return this->stop(); });
    rpc_server->bind(RAFT_RPC_CHECK_LEADER, [this]() { return this->is_leader(); });
    rpc_server->bind(RAFT_RPC_IS_STOPPED, [this]() { return this->is_stopped(); });
    rpc_server->bind(RAFT_RPC_NEW_COMMEND, [this](std::vector<u8> data, int cmd_size) { return this->new_command(data, cmd_size); });
    rpc_server->bind(RAFT_RPC_SAVE_SNAPSHOT, [this]() { return this->save_snapshot(); });
    rpc_server->bind(RAFT_RPC_GET_SNAPSHOT, [this]() { return this->get_snapshot(); });

    rpc_server->bind(RAFT_RPC_REQUEST_VOTE, [this](RequestVoteArgs arg) { return this->request_vote(arg); });
    rpc_server->bind(RAFT_RPC_APPEND_ENTRY, [this](RpcAppendEntriesArgs arg) { return this->append_entries(arg); });
    rpc_server->bind(RAFT_RPC_INSTALL_SNAPSHOT, [this](InstallSnapshotArgs arg) { return this->install_snapshot(arg); });

   /* Lab3: Your code here */ 

    thread_pool = std::make_unique<ThreadPool>(4);
    // init client map keys
    for (auto &cfg : node_configs) {
        rpc_clients_map[cfg.node_id] = nullptr;
    }
    state = std::make_unique<StateMachine>();

    // init persistent storage
    std::filesystem::create_directories("/tmp/raft_log");
    std::string log_file = "/tmp/raft_log/raft_" + std::to_string(my_id) + ".log";
    auto bm = std::make_shared<BlockManager>(log_file);
    log_storage = std::make_unique<RaftLog<Command>>(bm);

    network_available.assign(node_configs.size(), true);
    stopped = true;
    role = RaftRole::Follower;
    leader_id = -1;
    commit_index = 0;
    last_applied = 0;

    // restore logs/term/vote/snapshot
    log_entries.clear();
    std::vector<typename RaftLog<Command>::PersistLogEntry> stored_logs;
    int stored_term = 0;
    int stored_vote = -1;
    int stored_snap_index = 0;
    int stored_snap_term = 0;
    std::vector<u8> stored_snapshot;
    log_storage->restore(stored_term, stored_vote, stored_snap_index, stored_snap_term, stored_snapshot, stored_logs);
    current_term = stored_term;
    voted_for = stored_vote;
    snapshot_index = stored_snap_index;
    snapshot_term = stored_snap_term;
    snapshot_data = stored_snapshot;

    if (!stored_logs.empty()) {
        for (auto &sl : stored_logs) {
            LogEntry e;
            e.term = sl.term;
            e.index = sl.index;
            e.cmd_size = sl.cmd_size;
            e.data = sl.data;
            log_entries.push_back(std::move(e));
        }
    } else {
        LogEntry dummy;
        dummy.term = snapshot_term;
        dummy.index = snapshot_index;
        dummy.cmd_size = 0;
        log_entries.push_back(dummy);
    }

    if (!snapshot_data.empty()) {
        // apply snapshot to state
        state->apply_snapshot(snapshot_data);
    }
    commit_index = std::max(commit_index, snapshot_index);
    last_applied = std::max(last_applied, snapshot_index);

    next_index.assign(node_configs.size(), last_log_index() + 1);
    match_index.assign(node_configs.size(), 0);
    int my_idx = get_config_idx(my_id);
    if (my_idx >= 0) {
        match_index[my_idx] = last_log_index();
    }
    // seed rng
    auto seed = static_cast<unsigned long>(
        std::chrono::high_resolution_clock::now().time_since_epoch().count()
    ) ^ (static_cast<unsigned long>(my_id) << 16);
    rng.seed(seed);
    election_deadline = std::chrono::steady_clock::now() + rand_timeout();
    // ensure storage initialized
    {
        std::unique_lock<std::mutex> lk(mtx);
        persist_state_locked();
    }

    rpc_server->run(true, configs.size()); 
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::persist_state_locked() {
    if (!log_storage) return;
    std::vector<typename RaftLog<Command>::PersistLogEntry> logs;
    logs.reserve(log_entries.size());
    for (auto &e : log_entries) {
        typename RaftLog<Command>::PersistLogEntry pe;
        pe.term = e.term;
        pe.index = e.index;
        pe.cmd_size = e.cmd_size;
        pe.data = e.data;
        logs.push_back(std::move(pe));
    }
    log_storage->persist(current_term, voted_for, snapshot_index, snapshot_term, snapshot_data, logs);
}

template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::~RaftNode()
{
    stop();

    thread_pool.reset();
    rpc_server.reset();
    state.reset();
    log_storage.reset();
}

/******************************************************************

                        RPC Interfaces

*******************************************************************/


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::start() -> int
{
    /* Lab3: Your code here
       >> You may refer to test files in order to get a better understanding of these interfaces. */

    {
        std::unique_lock<std::mutex> lk(mtx);
        stopped.store(false);
        // reset timers
        election_deadline = std::chrono::steady_clock::now() + rand_timeout();
    }
    // ensure clients connected
    {
        std::unique_lock<std::mutex> clients_lock(clients_mtx);
        for (auto &cfg : node_configs) {
            if (cfg.node_id == my_id) continue;
            if (rpc_clients_map[cfg.node_id] == nullptr) {
                rpc_clients_map[cfg.node_id] = std::make_unique<RpcClient>(cfg.ip_address, cfg.port, true);
            }
        }
    }
    background_election = std::make_unique<std::thread>(&RaftNode::run_background_election, this);
    background_ping = std::make_unique<std::thread>(&RaftNode::run_background_ping, this);
    background_commit = std::make_unique<std::thread>(&RaftNode::run_background_commit, this);
    background_apply = std::make_unique<std::thread>(&RaftNode::run_background_apply, this);

    return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::stop() -> int
{
    {
        std::unique_lock<std::mutex> lk(mtx);
        stopped.store(true);
    }
    if (background_election && background_election->joinable()) background_election->join();
    if (background_ping && background_ping->joinable()) background_ping->join();
    if (background_commit && background_commit->joinable()) background_commit->join();
    if (background_apply && background_apply->joinable()) background_apply->join();
    return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_leader() -> std::tuple<bool, int>
{
    std::unique_lock<std::mutex> lk(mtx);
    return std::make_tuple(role == RaftRole::Leader, current_term);
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_stopped() -> bool
{
    return stopped.load();
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::new_command(std::vector<u8> cmd_data, int cmd_size) -> std::tuple<bool, int, int>
{
    std::unique_lock<std::mutex> lk(mtx);
    if (role != RaftRole::Leader) {
        return std::make_tuple(false, current_term, -1);
    }
    LogEntry e;
    e.term = current_term;
    e.index = last_log_index() + 1;
    e.cmd_size = cmd_size;
    e.data = std::move(cmd_data);
    log_entries.push_back(std::move(e));
    // leader自身匹配
    int my_idx = get_config_idx(my_id);
    if (my_idx >= 0) {
        match_index[my_idx] = last_log_index();
        next_index[my_idx] = last_log_index() + 1;
    }
    persist_state_locked();
    return std::make_tuple(true, current_term, last_log_index());
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::save_snapshot() -> bool
{
    std::unique_lock<std::mutex> lk(mtx);
    if (commit_index <= snapshot_index) {
        return true;
    }
    // ensure state up to date
    while (last_applied < commit_index) {
        int next_idx = last_applied + 1;
        if (!has_log_index(next_idx)) break;
        LogEntry e = *log_at(next_idx);
        last_applied = next_idx;
        lk.unlock();
        Command cmd;
        cmd.deserialize(e.data, e.cmd_size);
        state->apply_log(cmd);
        lk.lock();
    }
    int target_idx = commit_index;
    int target_term = term_at(target_idx);
    auto snap = state->snapshot();

    int old_last = last_log_index();
    std::vector<LogEntry> new_logs;
    LogEntry dummy;
    dummy.term = target_term;
    dummy.index = target_idx;
    dummy.cmd_size = 0;
    new_logs.push_back(dummy);
    for (int idx = target_idx + 1; idx <= old_last; ++idx) {
        auto *e = log_at(idx);
        if (e) new_logs.push_back(*e);
    }
    log_entries.swap(new_logs);
    snapshot_index = target_idx;
    snapshot_term = target_term;
    snapshot_data = std::move(snap);
    if (last_applied < snapshot_index) last_applied = snapshot_index;
    if (commit_index < snapshot_index) commit_index = snapshot_index;
    persist_state_locked();
    return true;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::get_snapshot() -> std::vector<u8>
{
    std::unique_lock<std::mutex> lk(mtx);
    if (snapshot_data.empty()) {
        snapshot_data = state->snapshot();
    }
    return snapshot_data;
}

/******************************************************************

                         Internal RPC Related

*******************************************************************/


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::request_vote(RequestVoteArgs args) -> RequestVoteReply
{
    std::unique_lock<std::mutex> lk(mtx);
    RequestVoteReply rep;
    rep.term = current_term;
    rep.vote_granted = false;

    if (args.term < current_term) {
        rep.term = current_term;
        rep.vote_granted = false;
        return rep;
    }
    if (args.term > current_term) {
        current_term = args.term;
        role = RaftRole::Follower;
        voted_for = -1;
        leader_id = -1;
        persist_state_locked();
    }
    // 日志新旧性判断：候选人必须至少与自己一样新
    int my_last_term = last_log_term();
    int my_last_idx = last_log_index();
    bool up_to_date = false;
    if (args.last_log_term > my_last_term) {
        up_to_date = true;
    } else if (args.last_log_term == my_last_term && args.last_log_index >= my_last_idx) {
        up_to_date = true;
    }
    // Part1: 不检查日志新旧，直接按投票规则
    if (up_to_date && (voted_for == -1 || voted_for == args.candidate_id)) {
        voted_for = args.candidate_id;
        rep.vote_granted = true;
        rep.term = current_term;
        // 重置选举超时
        election_deadline = std::chrono::steady_clock::now() + rand_timeout();
        persist_state_locked();
    }
    return rep;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_request_vote_reply(int target, const RequestVoteArgs arg, const RequestVoteReply reply)
{
    std::unique_lock<std::mutex> lk(mtx);
    if (stopped.load()) return;
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        leader_id = -1;
        persist_state_locked();
        return;
    }
    if (role != RaftRole::Candidate) return;
    if (arg.term != election_term_tracking) return;
    if (reply.vote_granted) {
        votes_granted++;
        if (votes_granted >= majority()) {
            role = RaftRole::Leader;
            leader_id = my_id;
            reset_leader_state_locked();
            // 成为 leader 立即发送一次心跳
            lk.unlock();
            AppendEntriesArgs<Command> hb;
            hb.term = current_term;
            hb.leader_id = my_id;
            hb.prev_log_index = 0;
            hb.prev_log_term = 0;
            hb.leader_commit = commit_index;
            for (auto &cfg : node_configs) {
                if (cfg.node_id == my_id) continue;
                send_append_entries(cfg.node_id, hb);
            }
            lk.lock();
        }
    }
    return;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::append_entries(RpcAppendEntriesArgs rpc_arg) -> AppendEntriesReply
{
    std::unique_lock<std::mutex> lk(mtx);
    AppendEntriesReply rep;
    rep.term = current_term;
    rep.success = false;
    bool changed = false;
    if (rpc_arg.term < current_term) {
        rep.term = current_term;
        rep.success = false;
        return rep;
    }
    if (rpc_arg.term > current_term) {
        current_term = rpc_arg.term;
        role = RaftRole::Follower;
        voted_for = -1;
        changed = true;
        persist_state_locked();
    }
    leader_id = rpc_arg.leader_id;
    // 心跳：仅重置超时
    election_deadline = std::chrono::steady_clock::now() + rand_timeout();
    // ------ 日志一致性检查 ------
    int prev_idx = rpc_arg.prev_log_index;
    if (prev_idx < 0) {
        rep.term = current_term;
        rep.success = false;
        return rep;
    }
    if (prev_idx > last_log_index()) {
        rep.term = current_term;
        rep.success = false;
        return rep;
    }
    if (prev_idx < snapshot_index) {
        rep.term = current_term;
        rep.success = false;
        return rep;
    }
    if (!has_log_index(prev_idx) || term_at(prev_idx) != rpc_arg.prev_log_term) {
        rep.term = current_term;
        rep.success = false;
        return rep;
    }
    // 匹配通过，处理附带 entries
    if (!rpc_arg.entries.empty()) {
        int insert_pos = prev_idx + 1;
        int phy_insert = logical_to_physical(insert_pos);
        if (phy_insert < (int)log_entries.size()) {
            log_entries.resize(std::max(1, phy_insert));  // 保留snapshot占位
            changed = true;
        }
        int idx = insert_pos;
        for (auto &raw : rpc_arg.entries) {
            LogEntry e = decode_entry(raw);
            e.index = idx;
            log_entries.push_back(e);
            idx++;
            changed = true;
        }
    }
    // 提交点
    if (rpc_arg.leader_commit > commit_index) {
        commit_index = std::min(rpc_arg.leader_commit, last_log_index());
    }
    if (changed) {
        persist_state_locked();
    }
    rep.term = current_term;
    rep.success = true;
    return rep;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_append_entries_reply(int node_id, const AppendEntriesArgs<Command> arg, const AppendEntriesReply reply)
{
    std::unique_lock<std::mutex> lk(mtx);
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        leader_id = -1;
        persist_state_locked();
        return;
    }
    if (role != RaftRole::Leader) return;
    int node_idx = get_config_idx(node_id);
    if (node_idx < 0) return;
    
    if (!reply.success) {
        if (arg.term == current_term) {
            next_index[node_idx] = std::max(1, next_index[node_idx] - 1);
        }
        return;
    }
    // success
    int sent = static_cast<int>(arg.entries.size());
    next_index[node_idx] = arg.prev_log_index + sent + 1;
    match_index[node_idx] = next_index[node_idx] - 1;

    // 更新 commit_index 按多数规则
    int N = last_log_index();
    for (int idx = N; idx > commit_index && idx > 0; --idx) {
        if (!has_log_index(idx)) continue;
        int cnt = 1; // self
        for (size_t i = 0; i < match_index.size() && i < node_configs.size(); ++i) {
            if (node_configs[i].node_id == my_id) continue;
            if (match_index[i] >= idx) cnt++;
        }
        if (cnt >= majority() && term_at(idx) == current_term) {
            commit_index = idx;
            break;
        }
    }
}


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::install_snapshot(InstallSnapshotArgs args) -> InstallSnapshotReply
{
    InstallSnapshotReply rep;
    std::unique_lock<std::mutex> lk(mtx);
    rep.term = current_term;
    rep.success = false;
    if (args.term < current_term) {
        return rep;
    }
    if (args.term > current_term) {
        current_term = args.term;
        role = RaftRole::Follower;
        voted_for = -1;
    }
    leader_id = args.leader_id;
    election_deadline = std::chrono::steady_clock::now() + rand_timeout();

    if (args.last_included_index <= snapshot_index) {
        rep.term = current_term;
        rep.success = true;
        return rep;
    }

    // apply snapshot
    snapshot_index = args.last_included_index;
    snapshot_term = args.last_included_term;
    snapshot_data = args.snapshot;

    int old_last = last_log_index();
    std::vector<LogEntry> new_logs;
    LogEntry dummy;
    dummy.term = snapshot_term;
    dummy.index = snapshot_index;
    dummy.cmd_size = 0;
    new_logs.push_back(dummy);
    for (int idx = snapshot_index + 1; idx <= old_last; ++idx) {
        auto *e = log_at(idx);
        if (e) new_logs.push_back(*e);
    }
    log_entries.swap(new_logs);
    commit_index = std::max(commit_index, snapshot_index);
    last_applied = std::max(last_applied, snapshot_index);
    auto snap_copy = snapshot_data;
    lk.unlock();
    state->apply_snapshot(snap_copy);
    lk.lock();
    persist_state_locked();
    rep.term = current_term;
    rep.success = true;
    return rep;
}


template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_install_snapshot_reply(int node_id, const InstallSnapshotArgs arg, const InstallSnapshotReply reply)
{
    std::unique_lock<std::mutex> lk(mtx);
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        leader_id = -1;
        persist_state_locked();
        return;
    }
    if (role != RaftRole::Leader) return;
    int idx = get_config_idx(node_id);
    if (idx < 0) return;
    next_index[idx] = snapshot_index + 1;
    match_index[idx] = snapshot_index;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_request_vote(int target_id, RequestVoteArgs arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    bool self_ok = network_stat;
    bool target_ok = target_id >= 0 && target_id < static_cast<int>(network_available.size()) ? network_available[target_id] : true;
    if (!self_ok || !target_ok) {
        return;
    }
    if (rpc_clients_map[target_id] == nullptr
        || rpc_clients_map[target_id]->get_connection_state() != rpc::client::connection_state::connected) {
        // (re)create client
        for (auto &cfg : node_configs) {
            if (cfg.node_id == target_id) {
                if (target_ok)
                    rpc_clients_map[target_id] = std::make_unique<RpcClient>(cfg.ip_address, cfg.port, true);
                break;
            }
        }
    }
    auto client = rpc_clients_map[target_id].get();
    clients_lock.unlock();
    if (!self_ok || !target_ok || client == nullptr || client->get_connection_state() != rpc::client::connection_state::connected) {
        return;
    }

    auto res = client->call(RAFT_RPC_REQUEST_VOTE, arg);
    try {
        if (res.is_ok()) {
            handle_request_vote_reply(target_id, arg, res.unwrap()->as<RequestVoteReply>());
        } else {
            // RPC fails
        }
    } catch (const std::exception &) {
        // ignore exception from broken connections
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_append_entries(int target_id, AppendEntriesArgs<Command> arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    bool self_ok = network_stat;
    bool target_ok = target_id >= 0 && target_id < static_cast<int>(network_available.size()) ? network_available[target_id] : true;
    if (!self_ok || !target_ok) {
        return;
    }
    if (rpc_clients_map[target_id] == nullptr 
        || rpc_clients_map[target_id]->get_connection_state() != rpc::client::connection_state::connected) {
        for (auto &cfg : node_configs) {
            if (cfg.node_id == target_id) {
                if (target_ok)
                    rpc_clients_map[target_id] = std::make_unique<RpcClient>(cfg.ip_address, cfg.port, true);
                break;
            }
        }
    }
    auto client = rpc_clients_map[target_id].get();
    clients_lock.unlock();
    if (!self_ok || !target_ok || client == nullptr || client->get_connection_state() != rpc::client::connection_state::connected) {
        return;
    }

    RpcAppendEntriesArgs rpc_arg = transform_append_entries_args(arg);
    try {
        auto res = client->call(RAFT_RPC_APPEND_ENTRY, rpc_arg);
        if (res.is_ok()) {
            handle_append_entries_reply(target_id, arg, res.unwrap()->as<AppendEntriesReply>());
        } else {
            // RPC fails
        }
    } catch (const std::exception &) {
        // ignore exception from broken connections
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_install_snapshot(int target_id, InstallSnapshotArgs arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    bool self_ok = network_stat;
    bool target_ok = target_id >= 0 && target_id < static_cast<int>(network_available.size()) ? network_available[target_id] : true;
    if (!self_ok || !target_ok) {
        return;
    }
    if (rpc_clients_map[target_id] == nullptr
        || rpc_clients_map[target_id]->get_connection_state() != rpc::client::connection_state::connected) {
        for (auto &cfg : node_configs) {
            if (cfg.node_id == target_id) {
                if (target_ok)
                    rpc_clients_map[target_id] = std::make_unique<RpcClient>(cfg.ip_address, cfg.port, true);
                break;
            }
        }
    }
    auto client = rpc_clients_map[target_id].get();
    clients_lock.unlock();
    if (!self_ok || !target_ok || client == nullptr || client->get_connection_state() != rpc::client::connection_state::connected) {
        return;
    }

    try {
        auto res = client->call(RAFT_RPC_INSTALL_SNAPSHOT, arg);
        if (res.is_ok()) { 
            handle_install_snapshot_reply(target_id, arg, res.unwrap()->as<InstallSnapshotReply>());
        } else {
            // RPC fails
        }
    } catch (const std::exception &) {
        // ignore exception from broken connections
    }
}


/******************************************************************

                        Background Workers

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_election() {
    // Periodly check the liveness of the leader.

    // Work for followers and candidates.

    /* Uncomment following code when you finish */
    while (true) {
        {
            if (is_stopped()) {
                return;
            }
            std::unique_lock<std::mutex> lk(mtx);
            if (role == RaftRole::Leader) {
                lk.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(30));
                continue;
            }
            auto now = std::chrono::steady_clock::now();
            if (role != RaftRole::Leader && now >= election_deadline) {
                // start election
                role = RaftRole::Candidate;
                current_term += 1;
                voted_for = my_id;
                election_term_tracking = current_term;
                votes_granted = 1;
                election_deadline = now + rand_timeout();
                persist_state_locked();
                RequestVoteArgs args;
                args.term = current_term;
                args.candidate_id = my_id;
                args.last_log_index = last_log_index();
                args.last_log_term = last_log_term();
                // send to peers
                auto peers = node_configs;
                lk.unlock();
                for (auto &cfg : peers) {
                    if (cfg.node_id == my_id) continue;
                    send_request_vote(cfg.node_id, args);
                }
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_commit() {
    while (true) {
        if (is_stopped()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        
        std::vector<std::pair<int, AppendEntriesArgs<Command>>> messages;
        {
            std::unique_lock<std::mutex> lk(mtx);
            if (role != RaftRole::Leader) {
                continue;
            }
            
            for (size_t cfg_idx = 0; cfg_idx < node_configs.size(); ++cfg_idx) {
                auto &cfg = node_configs[cfg_idx];
                if (cfg.node_id == my_id) continue;
                
                if (next_index[cfg_idx] > last_log_index() + 1) {
                    next_index[cfg_idx] = last_log_index() + 1;
                }
                if (next_index[cfg_idx] < 1) {
                    next_index[cfg_idx] = 1;
                }
                
                int ni = next_index[cfg_idx];
                int prev_idx = ni - 1;

                int last_idx = last_log_index();
                if (ni <= snapshot_index) {
                    // follower too far behind, send snapshot
                    InstallSnapshotArgs sarg;
                    sarg.term = current_term;
                    sarg.leader_id = my_id;
                    sarg.last_included_index = snapshot_index;
                    sarg.last_included_term = snapshot_term;
                    sarg.snapshot = snapshot_data.empty() ? state->snapshot() : snapshot_data;
                    auto target = cfg.node_id;
                    lk.unlock();
                    send_install_snapshot(target, sarg);
                    lk.lock();
                    continue;
                }
                if (ni > last_idx) {
                    // follower is up-to-date; heartbeat thread handles liveness
                    continue;
                }
                
                AppendEntriesArgs<Command> arg;
                arg.term = current_term;
                arg.leader_id = my_id;
                arg.prev_log_index = prev_idx;
                arg.prev_log_term = term_at(prev_idx);
                arg.leader_commit = commit_index;
                arg.entries.clear();
                
                for (int idx = ni; idx <= last_idx; ++idx) {
                    auto *le = log_at(idx);
                    if (le) {
                        arg.entries.push_back(encode_entry(*le));
                    }
                }
                
                messages.push_back({cfg.node_id, arg});
            }
        }
        
        for (auto &msg : messages) {
            send_append_entries(msg.first, msg.second);
        }
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_apply() {
    // Periodly apply committed logs the state machine

    // Work for all the nodes.

    /* Uncomment following code when you finish */
    while (true) {
        if (is_stopped()) return;
        {
            std::unique_lock<std::mutex> lk(mtx);
            if (last_applied < snapshot_index) {
                last_applied = snapshot_index;
            }
            while (last_applied < commit_index) {
                last_applied++;
                int idx = last_applied;
                if (!has_log_index(idx)) continue;
                LogEntry e = *log_at(idx);
                lk.unlock();
                Command cmd;
                cmd.deserialize(e.data, e.cmd_size);
                state->apply_log(cmd);
                lk.lock();
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_ping() {
    while (true) {
        if (is_stopped()) {
            return;
        }
        std::this_thread::sleep_for(heartbeat_period);
        
        std::vector<std::pair<int, AppendEntriesArgs<Command>>> msgs;
        {
            std::unique_lock<std::mutex> lk(mtx);
            if (role != RaftRole::Leader) {
                continue;
            }
            for (size_t cfg_idx = 0; cfg_idx < node_configs.size(); ++cfg_idx) {
                auto &cfg = node_configs[cfg_idx];
                if (cfg.node_id == my_id) continue;

                // ensure bounds
                int ni = next_index[cfg_idx];
                if (ni < 1) ni = 1;
                if (ni > last_log_index() + 1) ni = last_log_index() + 1;
                int prev_idx = ni - 1;

                if (ni <= snapshot_index) {
                    InstallSnapshotArgs sarg;
                    sarg.term = current_term;
                    sarg.leader_id = my_id;
                    sarg.last_included_index = snapshot_index;
                    sarg.last_included_term = snapshot_term;
                    sarg.snapshot = snapshot_data.empty() ? state->snapshot() : snapshot_data;
                    lk.unlock();
                    send_install_snapshot(cfg.node_id, sarg);
                    lk.lock();
                    continue;
                }

                AppendEntriesArgs<Command> hb;
                hb.term = current_term;
                hb.leader_id = my_id;
                hb.prev_log_index = prev_idx;
                hb.prev_log_term = term_at(prev_idx);
                hb.leader_commit = commit_index;
                hb.entries.clear(); // heartbeat only
                msgs.push_back({cfg.node_id, hb});
            }
        }

        for (auto &m : msgs) {
            send_append_entries(m.first, m.second);
        }
    }
}

/******************************************************************

                          Test Functions (must not edit)

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_network(std::map<int, bool> &network_availability)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);

    /* record current network status */
    if (network_available.size() != node_configs.size()) {
        network_available.assign(node_configs.size(), true);
    }
    for (auto &kv : network_availability) {
        if (kv.first >= 0 && kv.first < static_cast<int>(network_available.size())) {
            network_available[kv.first] = kv.second;
        }
    }
    network_stat = network_availability[my_id];

    /* turn off network */
    if (!network_stat) {
        for (auto &&client: rpc_clients_map) {
            if (client.second != nullptr)
                client.second.reset();
        }

        return;
    }

    for (auto node_network: network_availability) {
        int node_id = node_network.first;
        bool node_status = node_network.second;

        if (node_status && rpc_clients_map[node_id] == nullptr) {
            RaftNodeConfig target_config;
            for (auto config: node_configs) {
                if (config.node_id == node_id) 
                    target_config = config;
            }

            rpc_clients_map[node_id] = std::make_unique<RpcClient>(target_config.ip_address, target_config.port, true);
        }

        if (!node_status && rpc_clients_map[node_id] != nullptr) {
            rpc_clients_map[node_id].reset();
        }
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_reliable(bool flag)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    for (auto &&client: rpc_clients_map) {
        if (client.second) {
            client.second->set_reliable(flag);
        }
    }
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::get_list_state_log_num()
{
    /* only applied to ListStateMachine*/
    std::unique_lock<std::mutex> lock(mtx);

    return state->num_append_logs;
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::rpc_count()
{
    int sum = 0;
    std::unique_lock<std::mutex> clients_lock(clients_mtx);

    for (auto &&client: rpc_clients_map) {
        if (client.second) {
            sum += client.second->count();
        }
    }
    
    return sum;
}

template <typename StateMachine, typename Command>
std::vector<u8> RaftNode<StateMachine, Command>::get_snapshot_direct()
{
    if (is_stopped()) {
        return std::vector<u8>();
    }

    std::unique_lock<std::mutex> lock(mtx);

    if (!state) return std::vector<u8>();

    return state->snapshot(); 
}

}