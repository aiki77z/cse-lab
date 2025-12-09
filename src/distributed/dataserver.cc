#include "distributed/dataserver.h"
#include "common/util.h"
#include "common/bitmap.h"

namespace chfs {

auto DataServer::initialize(std::string const &data_path) {
  /**
   * At first check whether the file exists or not.
   * If so, which means the distributed chfs has
   * already been initialized and can be rebuilt from
   * existing data.
   */
  bool is_initialized = is_file_exist(data_path);

  auto bm = std::shared_ptr<BlockManager>(
      new BlockManager(data_path, KDefaultBlockCnt));
  if (is_initialized) {
    block_allocator_ =
        std::make_shared<BlockAllocator>(bm, 0, false);
  } else {
    // We need to reserve some blocks for storing the version of each block
    block_allocator_ = std::shared_ptr<BlockAllocator>(
        new BlockAllocator(bm, 0, true));

    // Reserve version table blocks in the allocator bitmap to avoid allocation
    const usize total_blocks = bm->total_blocks();
    const usize versions_bytes = total_blocks * sizeof(version_t);
    const usize ver_blocks = (versions_bytes + bm->block_size() - 1) / bm->block_size();

    // bitmap occupies the first bitmap_block_cnt blocks starting at 0
    const usize bits_per_block = bm->block_size() * KBitsPerByte;
    const usize bitmap_block_cnt = (total_blocks + bits_per_block - 1) / bits_per_block;
    const usize version_base = bitmap_block_cnt;

    // Mark version blocks as allocated in the bitmap
    for (usize b = 0; b < ver_blocks; ++b) {
      auto block_id = static_cast<block_id_t>(version_base + b);
      auto bb_idx = block_id / bits_per_block; // bitmap block index
      auto bit_idx = block_id % bits_per_block; // bit within bitmap block
      std::vector<u8> buf(bm->block_size());
      bm->read_block(bb_idx, buf.data()).unwrap();
      Bitmap bmp(buf.data(), bm->block_size());
      bmp.set(bit_idx);
      bm->write_block(bb_idx, buf.data()).unwrap();
    }
  }

  // Initialize the RPC server and bind all handlers
  server_->bind("read_data", [this](block_id_t block_id, usize offset,
                                    usize len, version_t version) {
    return this->read_data(block_id, offset, len, version);
  });
  server_->bind("write_data", [this](block_id_t block_id, usize offset,
                                     std::vector<u8> &buffer) {
    return this->write_data(block_id, offset, buffer);
  });
  server_->bind("alloc_block", [this]() { return this->alloc_block(); });
  server_->bind("free_block", [this](block_id_t block_id) {
    return this->free_block(block_id);
  });

  // Launch the rpc server to listen for requests
  server_->run(true, num_worker_threads);
}

DataServer::DataServer(u16 port, const std::string &data_path)
    : server_(std::make_unique<RpcServer>(port)) {
  initialize(data_path);
}

DataServer::DataServer(std::string const &address, u16 port,
                       const std::string &data_path)
    : server_(std::make_unique<RpcServer>(address, port)) {
  initialize(data_path);
}

DataServer::~DataServer() { server_.reset(); }

// {Your code here}
auto DataServer::read_data(block_id_t block_id, usize offset, usize len,
                           version_t version) -> std::vector<u8> {
  std::lock_guard<std::mutex> lk(mtx_);
  // Validate bounds
  if (offset + len > block_allocator_->bm->block_size()) {
    return {};
  }

  // Compute version table parameters
  auto bm = block_allocator_->bm;
  const usize total_blocks = bm->total_blocks();
  const usize versions_bytes = total_blocks * sizeof(version_t);
  const usize ver_blocks = (versions_bytes + bm->block_size() - 1) / bm->block_size();
  const usize bits_per_block = bm->block_size() * KBitsPerByte;
  const usize bitmap_block_cnt = (total_blocks + bits_per_block - 1) / bits_per_block;
  const usize version_base = bitmap_block_cnt;

  // Read version of this block from disk
  // Version entries start at block 0
  auto entry_off_bytes = static_cast<usize>(block_id) * sizeof(version_t);
  auto ver_block_idx = version_base + entry_off_bytes / bm->block_size();
  auto ver_block_off = entry_off_bytes % bm->block_size();
  if (ver_block_idx >= ver_blocks) {
    return {};
  }
  std::vector<u8> verbuf(bm->block_size());
  bm->read_block(ver_block_idx, verbuf.data()).unwrap();
  version_t stored_ver = 0;
  memcpy(&stored_ver, verbuf.data() + ver_block_off, sizeof(version_t));
  if (stored_ver != version) {
    return {};
  }

  // Read block and return the requested slice
  std::vector<u8> full(bm->block_size());
  if (bm->read_block(block_id, full.data()).is_err()) {
    return {};
  }
  std::vector<u8> out(len);
  memcpy(out.data(), full.data() + offset, len);
  return out;
}

// {Your code here}
auto DataServer::write_data(block_id_t block_id, usize offset,
                            std::vector<u8> &buffer) -> bool {
  std::lock_guard<std::mutex> lk(mtx_);
  auto bm = block_allocator_->bm;
  if (offset + buffer.size() > bm->block_size()) {
    return false;
  }
  auto res = bm->write_partial_block(block_id, buffer.data(), offset, buffer.size());
  return res.is_ok();
}

// {Your code here}
auto DataServer::alloc_block() -> std::pair<block_id_t, version_t> {
  std::lock_guard<std::mutex> lk(mtx_);
  auto bm = block_allocator_->bm;
  const usize total_blocks = bm->total_blocks();
  const usize bits_per_block = bm->block_size() * KBitsPerByte;
  const usize bitmap_block_cnt = (total_blocks + bits_per_block - 1) / bits_per_block;
  const usize version_base = bitmap_block_cnt;

  auto ares = block_allocator_->allocate();
  if (ares.is_err()) return {0,0};
  auto block_id = ares.unwrap();

  // Zero the block
  bm->zero_block(block_id).unwrap();

  // Update version: read current, increment by 1, write back
  auto entry_off_bytes = static_cast<usize>(block_id) * sizeof(version_t);
  auto ver_block_idx = version_base + entry_off_bytes / bm->block_size();
  auto ver_block_off = entry_off_bytes % bm->block_size();
  std::vector<u8> verbuf(bm->block_size());
  bm->read_block(ver_block_idx, verbuf.data()).unwrap();
  version_t ver = 0;
  memcpy(&ver, verbuf.data() + ver_block_off, sizeof(version_t));
  ver += 1;
  memcpy(verbuf.data() + ver_block_off, &ver, sizeof(version_t));
  bm->write_block(ver_block_idx, verbuf.data()).unwrap();

  return {block_id, ver};
}

// {Your code here}
auto DataServer::free_block(block_id_t block_id) -> bool {
  std::lock_guard<std::mutex> lk(mtx_);
  auto bm = block_allocator_->bm;
  const usize total_blocks = bm->total_blocks();
  const usize bits_per_block = bm->block_size() * KBitsPerByte;
  const usize bitmap_block_cnt = (total_blocks + bits_per_block - 1) / bits_per_block;
  const usize version_base = bitmap_block_cnt;
  if (block_id < version_base) {
    return false;
  }

  // Increment version to invalidate old mappings
  auto entry_off_bytes = static_cast<usize>(block_id) * sizeof(version_t);
  auto ver_block_idx = version_base + entry_off_bytes / bm->block_size();
  auto ver_block_off = entry_off_bytes % bm->block_size();
  std::vector<u8> verbuf(bm->block_size());
  bm->read_block(ver_block_idx, verbuf.data()).unwrap();
  version_t ver = 0;
  memcpy(&ver, verbuf.data() + ver_block_off, sizeof(version_t));
  ver += 1;
  memcpy(verbuf.data() + ver_block_off, &ver, sizeof(version_t));
  bm->write_block(ver_block_idx, verbuf.data()).unwrap();

  // Zero and deallocate the block
  bm->zero_block(block_id).unwrap();
  auto res = block_allocator_->deallocate(block_id);
  return res.is_ok();
}
} // namespace chfs