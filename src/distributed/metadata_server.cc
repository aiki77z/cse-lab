#include "distributed/metadata_server.h"
#include "common/util.h"
#include "filesystem/directory_op.h"
#include <fstream>
#include <sstream>
#include <mutex>
#include <atomic>
namespace chfs {
  
static std::recursive_mutex g_meta_mutex;
inline auto MetadataServer::bind_handlers() {
  server_->bind("mknode",
                [this](u8 type, inode_id_t parent, std::string const &name) {
                  return this->mknode(type, parent, name);
                });
  server_->bind("unlink", [this](inode_id_t parent, std::string const &name) {
    return this->unlink(parent, name);
  });
  server_->bind("lookup", [this](inode_id_t parent, std::string const &name) {
    return this->lookup(parent, name);
  });
  server_->bind("get_block_map",
                [this](inode_id_t id) { return this->get_block_map(id); });
  server_->bind("alloc_block",
                [this](inode_id_t id) { return this->allocate_block(id); });
  server_->bind("free_block",
                [this](inode_id_t id, block_id_t block, mac_id_t machine_id) {
                  return this->free_block(id, block, machine_id);
                });
  server_->bind("readdir", [this](inode_id_t id) { return this->readdir(id); });
  server_->bind("get_type_attr",
                [this](inode_id_t id) { return this->get_type_attr(id); });
}

inline auto MetadataServer::init_fs(const std::string &data_path) {
  /**
   * Check whether the metadata exists or not.
   * If exists, we wouldn't create one from scratch.
   */
  bool is_initialed = is_file_exist(data_path);

  auto block_manager = std::shared_ptr<BlockManager>(nullptr);
  if (is_log_enabled_) {
    block_manager =
        std::make_shared<BlockManager>(data_path, KDefaultBlockCnt, true);
  } else {
    block_manager = std::make_shared<BlockManager>(data_path, KDefaultBlockCnt);
  }

  CHFS_ASSERT(block_manager != nullptr, "Cannot create block manager.");

  if (is_initialed) {
    auto origin_res = FileOperation::create_from_raw(block_manager);
    std::cout << "Restarting..." << std::endl;
    if (origin_res.is_err()) {
      std::cerr << "Original FS is bad, please remove files manually."
                << std::endl;
      exit(1);
    }

    operation_ = origin_res.unwrap();
  } else {
    operation_ = std::make_shared<FileOperation>(block_manager,
                                                 DistributedMaxInodeSupported);
    std::cout << "We should init one new FS..." << std::endl;
    /**
     * If the filesystem on metadata server is not initialized, create
     * a root directory.
     */
    auto init_res = operation_->alloc_inode(InodeType::Directory);
    if (init_res.is_err()) {
      std::cerr << "Cannot allocate inode for root directory." << std::endl;
      exit(1);
    }

    CHFS_ASSERT(init_res.unwrap() == 1, "Bad initialization on root dir.");
  }

  running = false;
  num_data_servers =
      0; // Default no data server. Need to call `reg_server` to add.

  if (is_log_enabled_) {
    if (may_failed_)
      operation_->block_manager_->set_may_fail(true);
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled_);
  }

  bind_handlers();

  /**
   * The metadata server wouldn't start immediately after construction.
   * It should be launched after all the data servers are registered.
   */
}

MetadataServer::MetadataServer(u16 port, const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

MetadataServer::MetadataServer(std::string const &address, u16 port,
                               const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(address, port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

// {Your code here}
auto MetadataServer::mknode(u8 type, inode_id_t parent, const std::string &name)
    -> inode_id_t {
  // TODO: Implement this function.
   std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  if (type == DirectoryType) {
    auto res = operation_->mkdir(parent, name.c_str());
    if (res.is_err()) {
      return 0;
    }
    return res.unwrap();
  } else {
    auto res = operation_->mkfile(parent, name.c_str());
    if (res.is_err()) {
      return 0;
    }
    return res.unwrap();
  }
  //UNIMPLEMENTED();

  //return 0;
}

// {Your code here}
auto MetadataServer::unlink(inode_id_t parent, const std::string &name)
    -> bool {
  // TODO: Implement this function.
  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  auto res = operation_->unlink(parent, name.c_str());
  return res.is_ok();
  //UNIMPLEMENTED();

  //return false;
}

// {Your code here}
auto MetadataServer::lookup(inode_id_t parent, const std::string &name)
    -> inode_id_t {
  // TODO: Implement this function.
  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  auto res = operation_->lookup(parent, name.c_str());
  if (res.is_err()) {
    return 0;
  }
  return res.unwrap();
  //UNIMPLEMENTED();

  //return 0;
}

// {Your code here}
auto MetadataServer::get_block_map(inode_id_t id) -> std::vector<BlockInfo> {
  // TODO: Implement this function.
   std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  std::vector<BlockInfo> map;
  auto file_res = operation_->read_file(id);
  if (file_res.is_err()) {
    return map;
  }
  auto content = file_res.unwrap();
  if (content.empty()) {
    return map;
  }
  std::string s(content.begin(), content.end());
  size_t pos = 0;
  while (pos < s.size()) {
    size_t next = s.find('/', pos);
    if (next == std::string::npos) next = s.size();
    auto entry = s.substr(pos, next - pos);
    if (!entry.empty()) {
      size_t c1 = entry.find(':');
      size_t c2 = entry.find(':', c1 == std::string::npos ? 0 : c1 + 1);
      if (c1 != std::string::npos && c2 != std::string::npos) {
        block_id_t bid = std::stoull(entry.substr(0, c1));
        mac_id_t mid = static_cast<mac_id_t>(std::stoul(entry.substr(c1 + 1, c2 - c1 - 1)));
        version_t ver = static_cast<version_t>(std::stoul(entry.substr(c2 + 1)));
        map.emplace_back(bid, mid, ver);
      }
    }
    pos = next + 1;
  }
  return map;
}

// {Your code here}
auto MetadataServer::allocate_block(inode_id_t id) -> BlockInfo {
  // TODO: Implement this function.

  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  // Choose a data server
  auto mac_id = generator.rand(1, num_data_servers);
  auto cli_it = clients_.find(mac_id);
  CHFS_ASSERT(cli_it != clients_.end(), "Bad machine id");
  auto res = cli_it->second->call("alloc_block");
  if (res.is_err()) {
    return {0, 0, 0};
  }
  auto p = res.unwrap()->as<std::pair<block_id_t, version_t>>();
  auto block_id = p.first;
  auto version = p.second;

  // Append mapping to file content
  auto cur = get_block_map(id);
  cur.emplace_back(block_id, mac_id, version);
  std::ostringstream oss;
  for (size_t i = 0; i < cur.size(); ++i) {
    auto [bid, mid, ver] = cur[i];
    oss << bid << ":" << mid << ":" << ver;
    if (i + 1 < cur.size()) oss << "/";
  }
  std::string str = oss.str();
  std::vector<u8> bytes(str.begin(), str.end());
  operation_->write_file(id, bytes).unwrap();
  return {block_id, mac_id, version};
}

// {Your code here}
auto MetadataServer::free_block(inode_id_t id, block_id_t block_id,
                                mac_id_t machine_id) -> bool {
  // TODO: Implement this function.

  //UNIMPLEMENTED();

  //return false;
  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
      // Issue RPC to data server to free block
  auto cli_it = clients_.find(machine_id);
  if (cli_it == clients_.end()) return false;
  auto resp = cli_it->second->call("free_block", block_id);
  if (resp.is_err() || !resp.unwrap()->as<bool>()) {
    return false;
  }

    // Remove mapping from file
  auto maps = get_block_map(id);
  std::vector<BlockInfo> newmaps;
  newmaps.reserve(maps.size());
  for (auto &bi : maps) {
    if (std::get<0>(bi) == block_id && std::get<1>(bi) == machine_id) {
      continue;
    }
    newmaps.push_back(bi);
  }
  std::ostringstream oss;
  for (size_t i = 0; i < newmaps.size(); ++i) {
    auto [bid, mid, ver] = newmaps[i];
    oss << bid << ":" << mid << ":" << ver;
    if (i + 1 < newmaps.size()) oss << "/";
  }
  std::string str = oss.str();
  std::vector<u8> bytes(str.begin(), str.end());
  operation_->write_file(id, bytes).unwrap();
  return true;
}

// {Your code here}
auto MetadataServer::readdir(inode_id_t node)
    -> std::vector<std::pair<std::string, inode_id_t>> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  std::vector<std::pair<std::string, inode_id_t>> entries;
  std::list<DirectoryEntry> dir_entries;
  auto res = read_directory(operation_.get(),node, dir_entries);
  if(res.is_err()) {
    return entries;
  } 
  for(auto &e : dir_entries){
    entries.emplace_back(e.name, e.id);
  }
  return entries;
}

// {Your code here}
auto MetadataServer::get_type_attr(inode_id_t id)
    -> std::tuple<u64, u64, u64, u64, u8> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();

  std::lock_guard<std::recursive_mutex> lk(g_meta_mutex);
  auto res = operation_->get_type_attr(id);
  if (res.is_err()) {
    return {0, 0, 0, 0, 0};
  }
  auto [type, attr] = res.unwrap();
  u64 size = 0;
  if(type == InodeType::FILE) {
    auto maps = get_block_map(id);
    size = maps.size() *  DiskBlockSize;
  }else{
    size = attr.size;
  }
  u8 t = (type == InodeType::FILE) ? RegularFileType : DirectoryType;
  return {size, attr.atime, attr.mtime, attr.ctime, t};
}

auto MetadataServer::reg_server(const std::string &address, u16 port,
                                bool reliable) -> bool {
  num_data_servers += 1;
  auto cli = std::make_shared<RpcClient>(address, port, reliable);
  clients_.insert(std::make_pair(num_data_servers, cli));

  return true;
}

auto MetadataServer::run() -> bool {
  if (running)
    return false;

  // Currently we only support async start
  server_->run(true, num_worker_threads);
  running = true;
  return true;
}

} // namespace chfs