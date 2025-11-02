#include "distributed/client.h"
#include "common/macros.h"
#include "common/util.h"
#include "distributed/metadata_server.h"

namespace chfs {

ChfsClient::ChfsClient() : num_data_servers(0) {}

auto ChfsClient::reg_server(ServerType type, const std::string &address,
                            u16 port, bool reliable) -> ChfsNullResult {
  switch (type) {
  case ServerType::DATA_SERVER:
    num_data_servers += 1;
    data_servers_.insert({num_data_servers, std::make_shared<RpcClient>(
                                                address, port, reliable)});
    break;
  case ServerType::METADATA_SERVER:
    metadata_server_ = std::make_shared<RpcClient>(address, port, reliable);
    break;
  default:
    std::cerr << "Unknown Type" << std::endl;
    exit(1);
  }

  return KNullOk;
}

// {Your code here}
auto ChfsClient::mknode(FileType type, inode_id_t parent,
                        const std::string &name) -> ChfsResult<inode_id_t> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();

    u8 t = (type == FileType::DIRECTORY) ? 2 : 1;
  auto res = metadata_server_->call("mknode", t, parent, name);
  if (res.is_err()) {
    return ChfsResult<inode_id_t>(res.unwrap_error());
  }
  auto id = res.unwrap()->as<inode_id_t>();
    if (id == 0) {
    return ChfsResult<inode_id_t>(ErrorType::AlreadyExist);
  }
  return ChfsResult<inode_id_t>(id);
  //return ChfsResult<inode_id_t>(0);
}

// {Your code here}
auto ChfsClient::unlink(inode_id_t parent, std::string const &name)
    -> ChfsNullResult {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
    auto res = metadata_server_->call("unlink", parent, name);
  if (res.is_err()) {
    return ChfsNullResult(res.unwrap_error());
  }
  bool ok = res.unwrap()->as<bool>();
  return ok ? KNullOk : ChfsNullResult(ErrorType::INVALID);
  //return KNullOk;
}

// {Your code here}
auto ChfsClient::lookup(inode_id_t parent, const std::string &name)
    -> ChfsResult<inode_id_t> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  auto res = metadata_server_->call("lookup", parent, name);
  if (res.is_err()) {
    return ChfsResult<inode_id_t>(res.unwrap_error());
  }
  return ChfsResult<inode_id_t>(res.unwrap()->as<inode_id_t>());
  //return ChfsResult<inode_id_t>(0);
}

// {Your code here}
auto ChfsClient::readdir(inode_id_t id)
    -> ChfsResult<std::vector<std::pair<std::string, inode_id_t>>> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  auto res = metadata_server_->call("readdir", id);
  if (res.is_err()) {
    return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(
        res.unwrap_error());
  }
  auto entries =
      res.unwrap()->as<std::vector<std::pair<std::string, inode_id_t>>>();
  return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(entries);
  //return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>({});
}

// {Your code here}
auto ChfsClient::get_type_attr(inode_id_t id)
    -> ChfsResult<std::pair<InodeType, FileAttr>> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  auto res = metadata_server_->call("get_type_attr", id);
  if (res.is_err()) {
    return ChfsResult<std::pair<InodeType, FileAttr>>(res.unwrap_error());
  }
   auto t = res.unwrap()->as<std::tuple<u64, u64, u64, u64, u8>>();
  FileAttr attr;
  attr.size = std::get<0>(t);
  attr.atime = std::get<1>(t);
  attr.mtime = std::get<2>(t);
  attr.ctime = std::get<3>(t);
  InodeType ty = (std::get<4>(t) == 1) ? InodeType::FILE : InodeType::Directory;
  return ChfsResult<std::pair<InodeType, FileAttr>>(std::make_pair(ty, attr));
  //return ChfsResult<std::pair<InodeType, FileAttr>>({});
}

/**
 * Read and Write operations are more complicated.
 */
// {Your code here}
auto ChfsClient::read_file(inode_id_t id, usize offset, usize size)
    -> ChfsResult<std::vector<u8>> {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  auto map_res = metadata_server_->call("get_block_map", id);
  if (map_res.is_err()) {
    return ChfsResult<std::vector<u8>>(map_res.unwrap_error());
  }
  auto blocks = map_res.unwrap()->as<std::vector<std::tuple<block_id_t, mac_id_t, version_t>>>();
  auto [first_idx,last_idx, first_off, last_sz] = dispatch_request(offset, size);
  if (blocks.empty() && size == 0)
  {
    return ChfsResult<std::vector<u8>>(std::vector<u8>());
  }
  std::vector<u8> result;
  result.reserve(size);
  for(usize idx = first_idx; idx <= last_idx; ++idx){
    if(idx >= blocks.size()){
      //out of bound
   usize part = (idx == first_idx && idx == last_idx)
                       ? size
                       : (idx == first_idx ? (DiskBlockSize - first_off)
                                           : (idx == last_idx ? last_sz : DiskBlockSize));
      result.insert(result.end(), part, 0);
      continue;
    }
    auto [bid, mid, ver] = blocks[idx];
    auto cli_it = data_servers_.find(mid);
    CHFS_ASSERT(cli_it != data_servers_.end(), "Bad data server id");
    usize part_off = (idx == first_idx) ? first_off : 0;
    usize part_len = (idx == first_idx && idx == last_idx)
                         ? size
                         : (idx == first_idx ? (DiskBlockSize - first_off)
                                             : (idx == last_idx ? last_sz : DiskBlockSize));
    auto r = cli_it->second->call("read_data", bid, part_off, part_len, ver);
    if (r.is_err()) {
      return ChfsResult<std::vector<u8>>(r.unwrap_error());
    }
    auto buf = r.unwrap()->as<std::vector<u8>>();
    // If version invalid, server returns 0-size -> treat as error
    if (buf.size() != part_len) {
      return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
    }
    result.insert(result.end(), buf.begin(), buf.end());
  }
  return ChfsResult<std::vector<u8>>(result);
  //return ChfsResult<std::vector<u8>>({});
}

// {Your code here}
auto ChfsClient::write_file(inode_id_t id, usize offset, std::vector<u8> data)
    -> ChfsNullResult {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
    auto map_res = metadata_server_->call("get_block_map", id);
  if (map_res.is_err()) {
    return ChfsNullResult(map_res.unwrap_error());
  }
  auto blocks = map_res.unwrap()->as<std::vector<std::tuple<block_id_t, mac_id_t, version_t>>>();
  auto [first_idx, last_idx, first_off, last_sz] = dispatch_request(offset, data.size());

  // Allocate blocks if needed
  while (blocks.size() <= last_idx) {
    auto ar = metadata_server_->call("alloc_block", id);
    if (ar.is_err()) return ChfsNullResult(ar.unwrap_error());
    auto bi = ar.unwrap()->as<std::tuple<block_id_t, mac_id_t, version_t>>();
    blocks.push_back(bi);
  }

  usize written = 0;
  for (usize idx = first_idx; idx <= last_idx; ++idx) {
    auto [bid, mid, ver] = blocks[idx];
    auto cli_it = data_servers_.find(mid);
    CHFS_ASSERT(cli_it != data_servers_.end(), "Bad data server id");
    usize part_off = (idx == first_idx) ? first_off : 0;
    usize part_len = (idx == first_idx && idx == last_idx)
                         ? data.size()
                         : (idx == first_idx ? (DiskBlockSize - first_off)
                                             : (idx == last_idx ? last_sz : DiskBlockSize));
    std::vector<u8> slice(part_len);
    memcpy(slice.data(), data.data() + written, part_len);
    auto w = cli_it->second->call("write_data", bid, part_off, slice);
    if (w.is_err() || !w.unwrap()->as<bool>()) {
      return ChfsNullResult(ErrorType::INVALID);
    }
    written += part_len;
  }      
  return KNullOk;
}

// {Your code here}
auto ChfsClient::free_file_block(inode_id_t id, block_id_t block_id,
                                 mac_id_t mac_id) -> ChfsNullResult {
  // TODO: Implement this function.
  //UNIMPLEMENTED();
  auto res = metadata_server_->call("free_block", id, block_id, mac_id);
  if(res.is_err()){
    return ChfsNullResult(res.unwrap_error());
  }
  bool ok = res.unwrap()->as<bool>();
  if(!ok){
    return ChfsNullResult(ErrorType::INVALID);
  }
  return KNullOk;
}

} // namespace chfs