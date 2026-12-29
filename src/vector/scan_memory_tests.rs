use super::*;

#[test]
fn every_default_is_one_limit() {
    let (one, other) = (ScanMemory::default(), ScanMemory::default());
    assert!(Arc::ptr_eq(&one.cache, &other.cache));
    let apart = ScanMemory::with_limit(1 << 20);
    assert!(!Arc::ptr_eq(&one.cache, &apart.cache));
}

#[test]
fn the_report_warns_only_when_the_images_do_not_fit() {
    let memory = ScanMemory::with_limit(0);
    assert_eq!(memory.limit_bytes(), Some(0));
    assert!(!memory.startup_report().contains("WARNING"));
    assert_eq!(ScanMemory::with_limit(u64::MAX).limit_bytes(), None);
}
