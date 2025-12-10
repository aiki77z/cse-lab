#pragma once

#include "rsm/raft/log.h"
#include "rpc/msgpack.hpp"

namespace chfs {

const std::string RAFT_RPC_START_NODE = "start node";
const std::string RAFT_RPC_STOP_NODE = "stop node";
const std::string RAFT_RPC_NEW_COMMEND = "new commend";
const std::string RAFT_RPC_CHECK_LEADER = "check leader";
const std::string RAFT_RPC_IS_STOPPED = "check stopped";
const std::string RAFT_RPC_SAVE_SNAPSHOT = "save snapshot";
const std::string RAFT_RPC_GET_SNAPSHOT = "get snapshot";

const std::string RAFT_RPC_REQUEST_VOTE = "request vote";
const std::string RAFT_RPC_APPEND_ENTRY = "append entries";
const std::string RAFT_RPC_INSTALL_SNAPSHOT = "install snapshot";

struct RequestVoteArgs {
    int term{0};
    int candidate_id{0};
    int last_log_index{0};
    int last_log_term{0};

    MSGPACK_DEFINE(term, candidate_id, last_log_index, last_log_term)
};

struct RequestVoteReply {
    int term{0};
    bool vote_granted{false};

    MSGPACK_DEFINE(term, vote_granted)
};

template <typename Command>
struct AppendEntriesArgs {
    int term{0};
    int leader_id{0};
    int prev_log_index{0};
    int prev_log_term{0};
    std::vector<std::vector<u8>> entries; // Part1可为空；Part2再使用
    int leader_commit{0};
};

struct RpcAppendEntriesArgs {
    int term{0};
    int leader_id{0};
    int prev_log_index{0};
    int prev_log_term{0};
    std::vector<std::vector<u8>> entries;
    int leader_commit{0};

    MSGPACK_DEFINE(term, leader_id, prev_log_index, prev_log_term, entries, leader_commit)
};

template <typename Command>
RpcAppendEntriesArgs transform_append_entries_args(const AppendEntriesArgs<Command> &arg)
{
    RpcAppendEntriesArgs r;
    r.term = arg.term;
    r.leader_id = arg.leader_id;
    r.prev_log_index = arg.prev_log_index;
    r.prev_log_term = arg.prev_log_term;
    r.entries = arg.entries;
    r.leader_commit = arg.leader_commit;
    return r;
}

template <typename Command>
AppendEntriesArgs<Command> transform_rpc_append_entries_args(const RpcAppendEntriesArgs &rpc_arg)
{
    AppendEntriesArgs<Command> a;
    a.term = rpc_arg.term;
    a.leader_id = rpc_arg.leader_id;
    a.prev_log_index = rpc_arg.prev_log_index;
    a.prev_log_term = rpc_arg.prev_log_term;
    a.entries = rpc_arg.entries;
    a.leader_commit = rpc_arg.leader_commit;
    return a;
}

struct AppendEntriesReply {
    int term{0};
    bool success{false};

    MSGPACK_DEFINE(term, success)
};

struct InstallSnapshotArgs {
    int term{0};
    int leader_id{0};
    int last_included_index{0};
    int last_included_term{0};
    std::vector<u8> snapshot;

    MSGPACK_DEFINE(term, leader_id, last_included_index, last_included_term, snapshot)
};

struct InstallSnapshotReply {
    int term{0};
    bool success{false};

    MSGPACK_DEFINE(term, success)
};

} /* namespace chfs */