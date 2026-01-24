//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// lru_k_replacer.cpp
//
// Identification: src/buffer/lru_k_replacer.cpp
//
// Copyright (c) 2015-2022, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/lru_k_replacer.h"

namespace bustub {

LRUKReplacer::LRUKReplacer(size_t num_frames, size_t k) : replacer_size_(num_frames), k_(k) {
  current_timestamp_ = 0;
  curr_size_ = 0;
}

auto LRUKReplacer::Evict(frame_id_t *frame_id) -> bool {
  std::scoped_lock<std::mutex> lock(latch_);

  if (curr_size_ == 0) {
    return false;
  }

  if (!less_than_k_list_.empty()) {
    for (auto it = less_than_k_list_.rbegin(); it != less_than_k_list_.rend(); it++) {
      auto frame = *it;
      if (node_store_[frame].is_evictable_) {
        less_than_k_list_.erase(less_than_k_map_[frame]);
        less_than_k_map_.erase(frame);
        node_store_.erase(frame);
        *frame_id = frame;
        curr_size_--;
        return true;
      }
    }
  }
  // 再在node_store中暴力查找
  int max_k_dist_id = -1;
  for (auto [id, node] : node_store_) {
    if (node.k_ >= k_ && node.is_evictable_) {
      if (max_k_dist_id == -1) {
        max_k_dist_id = id;
      } else {
        if (node.history_.back() < node_store_[max_k_dist_id].history_.back()) {
          max_k_dist_id = id;
        }
      }
    }
  }
  if (max_k_dist_id == -1) {
    return false;
  }
  *frame_id = max_k_dist_id;
  node_store_.erase(max_k_dist_id);
  curr_size_--;
  return true;
}

void LRUKReplacer::RecordAccess(frame_id_t frame_id) {
  std::scoped_lock<std::mutex> lock(latch_);

  if (frame_id > static_cast<int>(replacer_size_)) {
    return;
  }

  if (node_store_.find(frame_id) != node_store_.end()) {
    node_store_[frame_id].k_++;
    node_store_[frame_id].history_.push_front(current_timestamp_);
    if (node_store_[frame_id].k_ == k_) {
      less_than_k_list_.erase(less_than_k_map_[frame_id]);
      less_than_k_map_.erase(frame_id);
    } else if (node_store_[frame_id].k_ > k_) {
      node_store_[frame_id].history_.pop_back();
    }

  } else {
    LRUKNode node;
    // 最前面是头
    // A B C D
    // 链表采用头插法
    node.history_.push_front(current_timestamp_);
    node.k_ = 1;
    node.fid_ = frame_id;
    node.is_evictable_ = false;
    if (node.k_ < k_) {
      less_than_k_list_.push_front(frame_id);
      less_than_k_map_[frame_id] = less_than_k_list_.begin();
    }
    node_store_[frame_id] = node;
  }
  current_timestamp_++;
}

void LRUKReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::scoped_lock<std::mutex> lock(latch_);
  if (frame_id > static_cast<int>(replacer_size_)) {
    return;
  }

  if (node_store_.find(frame_id) == node_store_.end()) {
    return;
  }
  auto &node = node_store_[frame_id];
  if (node.is_evictable_ && !set_evictable) {
    curr_size_--;
    node.is_evictable_ = set_evictable;
  }
  if (!node.is_evictable_ && set_evictable) {
    curr_size_++;
    node.is_evictable_ = set_evictable;
  }
}

void LRUKReplacer::Remove(frame_id_t frame_id) {
  std::scoped_lock<std::mutex> lock(latch_);
  auto &node = node_store_[frame_id];
  if (!node.is_evictable_) {
    return;
  }
  if (node.k_ < k_) {
    less_than_k_list_.erase(less_than_k_map_[node.fid_]);
    less_than_k_map_.erase(node.fid_);
  }
  curr_size_--;
  node_store_.erase(node.fid_);
}

auto LRUKReplacer::Size() -> size_t {
  std::scoped_lock<std::mutex> lock(latch_);
  return curr_size_;
}

}  // namespace bustub