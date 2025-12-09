#include <algorithm>
#include <sstream>

#include "filesystem/directory_op.h"

namespace chfs {

/**
 * Some helper functions
 */
auto string_to_inode_id(std::string &data) -> inode_id_t {
  std::stringstream ss(data);
  inode_id_t inode;
  ss >> inode;
  return inode;
}

auto inode_id_to_string(inode_id_t id) -> std::string {
  std::stringstream ss;
  ss << id;
  return ss.str();
}

// {Your code here}
auto dir_list_to_string(const std::list<DirectoryEntry> &entries)
    -> std::string {
  std::ostringstream oss;
  usize cnt = 0;
  for (const auto &entry : entries) {
    oss << entry.name << ':' << entry.id;
    if (cnt < entries.size() - 1) {
      oss << '/';
    }
    cnt += 1;
  }
  return oss.str();
}

// {Your code here}
auto append_to_directory(std::string src, std::string filename, inode_id_t id)
    -> std::string {

  // Append the new directory entry to `src`.
  if (!src.empty()) {
    src += "/";
  }
  src += filename + ":" + inode_id_to_string(id);
  
  return src;
}

// {Your code here}
void parse_directory(std::string &src, std::list<DirectoryEntry> &list) {

  // Parse the directory content in format "name:inode/name:inode/..."
  list.clear();
  
  if (src.empty()) {
    return;
  }
  
  size_t pos = 0;
  while (pos < src.size()) {
    // Find the next '/' delimiter
    size_t next_slash = src.find('/', pos);
    if (next_slash == std::string::npos) {
      next_slash = src.size();
    }
    
    // Extract the entry "name:inode"
    std::string entry = src.substr(pos, next_slash - pos);
    
    // Find the ':' delimiter
    size_t colon_pos = entry.find(':');
    if (colon_pos != std::string::npos) {
      std::string name = entry.substr(0, colon_pos);
      std::string inode_str = entry.substr(colon_pos + 1);
      inode_id_t inode_id = string_to_inode_id(inode_str);
      
      list.push_back({name, inode_id});
    }
    
    // Move to the next entry
    pos = next_slash + 1;
  }

}

// {Your code here}
auto rm_from_directory(std::string src, std::string filename) -> std::string {

  auto res = std::string("");

  // Remove the directory entry from `src`.
  std::list<DirectoryEntry> entries;
  parse_directory(src, entries);
  
  // Remove the entry with the given filename
  for (auto it = entries.begin(); it != entries.end(); ++it) {
    if (it->name == filename) {
      entries.erase(it);
      break;
    }
  }
  
  // Convert the list back to string
  res = dir_list_to_string(entries);

  return res;
}

/**
 * { Your implementation here }
 */
auto read_directory(FileOperation *fs, inode_id_t id,
                    std::list<DirectoryEntry> &list) -> ChfsNullResult {
  
  // Read the directory file content
  auto read_res = fs->read_file(id);
  if (read_res.is_err()) {
    return ChfsNullResult(read_res.unwrap_error());
  }
  
  auto content = read_res.unwrap();
  
  // Convert to string
  std::string dir_content(content.begin(), content.end());
  
  // Parse the directory
  parse_directory(dir_content, list);

  return KNullOk;
}

// {Your code here}
auto FileOperation::lookup(inode_id_t id, const char *name)
    -> ChfsResult<inode_id_t> {
  std::list<DirectoryEntry> list;

  // Read the directory
  auto read_res = read_directory(this, id, list);
  if (read_res.is_err()) {
    return ChfsResult<inode_id_t>(read_res.unwrap_error());
  }

  // Search for the name
  for (const auto &entry : list) {
    if (entry.name == name) {
      return ChfsResult<inode_id_t>(entry.id);
    }
  }

  return ChfsResult<inode_id_t>(ErrorType::NotExist);
}

// {Your code here}
auto FileOperation::mk_helper(inode_id_t id, const char *name, InodeType type)
    -> ChfsResult<inode_id_t> {

  // 1. Check if `name` already exists in the parent.
  auto lookup_res = this->lookup(id, name);
  if (lookup_res.is_ok()) {
    // File already exists
    return ChfsResult<inode_id_t>(ErrorType::AlreadyExist);
  }

  // 2. Create the new inode.
  auto inode_res = this->alloc_inode(type);
  if (inode_res.is_err()) {
    return ChfsResult<inode_id_t>(inode_res.unwrap_error());
  }
  auto new_inode_id = inode_res.unwrap();

  // 3. Append the new entry to the parent directory.
  // Read the parent directory content
  auto read_res = this->read_file(id);
  if (read_res.is_err()) {
    return ChfsResult<inode_id_t>(read_res.unwrap_error());
  }
  auto content = read_res.unwrap();
  std::string dir_content(content.begin(), content.end());

  // Append the new entry
  dir_content = append_to_directory(dir_content, std::string(name), new_inode_id);

  // Write back the parent directory
  std::vector<u8> new_content(dir_content.begin(), dir_content.end());
  auto write_res = this->write_file(id, new_content);
  if (write_res.is_err()) {
    return ChfsResult<inode_id_t>(write_res.unwrap_error());
  }

  return ChfsResult<inode_id_t>(new_inode_id);
}

// {Your code here}
auto FileOperation::unlink(inode_id_t parent, const char *name)
    -> ChfsNullResult {

  // 1. Lookup the file to get its inode id
  auto lookup_res = this->lookup(parent, name);
  if (lookup_res.is_err()) {
    return ChfsNullResult(lookup_res.unwrap_error());
  }
  auto inode_id = lookup_res.unwrap();

  // 2. Remove the file
  auto remove_res = this->remove_file(inode_id);
  if (remove_res.is_err()) {
    return ChfsNullResult(remove_res.unwrap_error());
  }

  // 3. Remove the entry from the parent directory.
  // Read the parent directory content
  auto read_res = this->read_file(parent);
  if (read_res.is_err()) {
    return ChfsNullResult(read_res.unwrap_error());
  }
  auto content = read_res.unwrap();
  std::string dir_content(content.begin(), content.end());

  // Remove the entry
  dir_content = rm_from_directory(dir_content, std::string(name));

  // Write back the parent directory
  std::vector<u8> new_content(dir_content.begin(), dir_content.end());
  auto write_res = this->write_file(parent, new_content);
  if (write_res.is_err()) {
    return ChfsNullResult(write_res.unwrap_error());
  }
  
  return KNullOk;
}

} // namespace chfs
