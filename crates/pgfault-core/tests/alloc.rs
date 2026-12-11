//! Fast-path allocation gate.
//!
//! The relay must not allocate per message. This test installs a counting
//! global allocator, warms the matcher, then runs 50,000 non-matching decisions
//! and asserts fewer than 0.05 allocations per message. Setup allocations are
//! amortised across the loop; the per-message path itself must be silent.

#![allow(unsafe_code, reason = "the allocation gate wraps the system allocator")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

#[test]
fn fast_path_allocates_less_than_the_budget_per_message() {
    // Warm up caches and one-time setup.
    pgfault_core::__bench_match_hot_path(1_000);

    let iterations = 50_000u32;
    ALLOCATIONS.store(0, Ordering::Relaxed);
    pgfault_core::__bench_match_hot_path(iterations);
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);

    let per_message = allocations as f64 / f64::from(iterations);
    assert!(
        per_message < 0.05,
        "{allocations} allocations over {iterations} messages = {per_message:.4}/message; budget 0.05"
    );
}
