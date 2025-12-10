#pragma once

#include "common/macros.h"
#include "block/manager.h"
#include <mutex>
#include <vector>
#include <cstring>
#include <cstdint>
#include <algorithm>

namespace chfs {

/** 
 * RaftLog uses a BlockManager to manage the data.
 */
template <typename Command>
class RaftLog {
public:
    struct PersistLogEntry {
        int term{0};
        int index{0};
        int cmd_size{0};
        std::vector<u8> data;
    };

    RaftLog(std::shared_ptr<BlockManager> bm);
    ~RaftLog();

    /* Restore persisted state. Return true if valid data was found. */
    bool restore(int &term, int &voted_for, int &snapshot_index, int &snapshot_term,
                 std::vector<u8> &snapshot_data, std::vector<PersistLogEntry> &logs);
    // Backward-compatible overload (snapshot disabled)
    bool restore(int &term, int &voted_for, std::vector<PersistLogEntry> &logs) {
        std::vector<u8> snap;
        int snap_idx = 0, snap_term = 0;
        return restore(term, voted_for, snap_idx, snap_term, snap, logs);
    }

    /* Persist current_term, voted_for, snapshot and logs. */
    void persist(int term, int voted_for, int snapshot_index, int snapshot_term,
                 const std::vector<u8> &snapshot_data, const std::vector<PersistLogEntry> &logs);
    // Backward-compatible overload (snapshot disabled)
    void persist(int term, int voted_for, const std::vector<PersistLogEntry> &logs) {
        static std::vector<u8> empty_snap;
        persist(term, voted_for, 0, 0, empty_snap, logs);
    }

private:
    std::shared_ptr<BlockManager> bm_;
    std::mutex mtx;

    const uint32_t kMagic = 0xdecafbad;

    inline usize capacity_bytes() const {
        return bm_->total_blocks() * bm_->block_size();
    }

    static void append_int(std::vector<u8> &buf, int v) {
        uint32_t tv = static_cast<uint32_t>(v);
        u8 bytes[4];
        memcpy(bytes, &tv, 4);
        buf.insert(buf.end(), bytes, bytes + 4);
    }

    static int read_int(const std::vector<u8> &buf, size_t &offset) {
        int v = 0;
        if (offset + 4 > buf.size()) return 0;
        memcpy(&v, buf.data() + offset, 4);
        offset += 4;
        return v;
    }

    void write_buffer(const std::vector<u8> &buf);
    std::vector<u8> read_all();
};

template <typename Command>
RaftLog<Command>::RaftLog(std::shared_ptr<BlockManager> bm)
{
    bm_ = bm;
}

template <typename Command>
RaftLog<Command>::~RaftLog()
{
}

template <typename Command>
void RaftLog<Command>::write_buffer(const std::vector<u8> &buf)
{
    usize blk_sz = bm_->block_size();
    usize total = capacity_bytes();
    CHFS_ASSERT(buf.size() <= total, "Persist buffer exceeds capacity");

    usize blocks = (buf.size() + blk_sz - 1) / blk_sz;
    if (blocks == 0) blocks = 1; // at least persist the header block
    std::vector<u8> block(blk_sz, 0);
    for (usize i = 0; i < blocks; ++i) {
        std::fill(block.begin(), block.end(), 0);
        usize begin = i * blk_sz;
        usize end = std::min<usize>(begin + blk_sz, static_cast<usize>(buf.size()));
        if (begin < buf.size()) {
            memcpy(block.data(), buf.data() + begin, end - begin);
        }
        bm_->write_block(static_cast<block_id_t>(i), block.data());
    }
}

template <typename Command>
std::vector<u8> RaftLog<Command>::read_all()
{
    usize blk_sz = bm_->block_size();
    usize blocks = bm_->total_blocks();
    std::vector<u8> buf(blocks * blk_sz, 0);
    for (usize i = 0; i < blocks; ++i) {
        bm_->read_block(static_cast<block_id_t>(i), buf.data() + i * blk_sz);
    }
    return buf;
}

template <typename Command>
bool RaftLog<Command>::restore(int &term, int &voted_for, int &snapshot_index, int &snapshot_term,
                               std::vector<u8> &snapshot_data, std::vector<PersistLogEntry> &logs)
{
    std::unique_lock<std::mutex> lk(mtx);
    auto raw = read_all();
    size_t offset = 0;
    if (raw.size() < 24) return false;
    uint32_t magic = 0;
    memcpy(&magic, raw.data(), 4);
    if (magic != kMagic) return false;
    offset += 4;
    term = read_int(raw, offset);
    voted_for = read_int(raw, offset);
    snapshot_index = read_int(raw, offset);
    snapshot_term = read_int(raw, offset);
    int snap_sz = read_int(raw, offset);
    if (snap_sz < 0 || offset + static_cast<size_t>(snap_sz) > raw.size()) return false;
    snapshot_data.assign(raw.begin() + offset, raw.begin() + offset + snap_sz);
    offset += snap_sz;
    int log_cnt = read_int(raw, offset);
    if (log_cnt < 0) return false;
    logs.clear();
    for (int i = 0; i < log_cnt; ++i) {
        if (offset + 12 > raw.size()) break;
        PersistLogEntry e;
        e.term = read_int(raw, offset);
        e.index = read_int(raw, offset);
        e.cmd_size = read_int(raw, offset);
        if (e.cmd_size < 0 || offset + static_cast<size_t>(e.cmd_size) > raw.size()) {
            break;
        }
        e.data.resize(e.cmd_size);
        memcpy(e.data.data(), raw.data() + offset, e.cmd_size);
        offset += e.cmd_size;
        logs.push_back(std::move(e));
    }
    return true;
}

template <typename Command>
void RaftLog<Command>::persist(int term, int voted_for, int snapshot_index, int snapshot_term,
                               const std::vector<u8> &snapshot_data, const std::vector<PersistLogEntry> &logs)
{
    std::unique_lock<std::mutex> lk(mtx);
    std::vector<u8> buf;
    append_int(buf, static_cast<int>(kMagic));
    append_int(buf, term);
    append_int(buf, voted_for);
    append_int(buf, snapshot_index);
    append_int(buf, snapshot_term);
    append_int(buf, static_cast<int>(snapshot_data.size()));
    if (!snapshot_data.empty()) {
        buf.insert(buf.end(), snapshot_data.begin(), snapshot_data.end());
    }
    append_int(buf, static_cast<int>(logs.size()));
    for (auto &e : logs) {
        append_int(buf, e.term);
        append_int(buf, e.index);
        append_int(buf, e.cmd_size);
        if (!e.data.empty()) {
            buf.insert(buf.end(), e.data.begin(), e.data.end());
        }
    }
    CHFS_ASSERT(buf.size() <= capacity_bytes(), "Persist data too large");
    write_buffer(buf);
}

} /* namespace chfs */
