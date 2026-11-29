use std::ffi::CStr;
use std::os::raw::c_char;

#[test]
fn check_builtin_features() {
    let conf = unsafe { rdkafka_sys::rd_kafka_conf_new() };
    assert!(!conf.is_null());

    let mut buf = [0u8; 512];
    let mut size = buf.len();
    let res = unsafe {
        rdkafka_sys::rd_kafka_conf_get(
            conf,
            b"builtin.features\0".as_ptr() as *const c_char,
            buf.as_mut_ptr() as *mut c_char,
            &mut size,
        )
    };
    unsafe { rdkafka_sys::rd_kafka_conf_destroy(conf) };

    assert_eq!(res, rdkafka_sys::rd_kafka_conf_res_t::RD_KAFKA_CONF_OK);
    let raw = unsafe { CStr::from_ptr(buf.as_ptr() as *const c_char) }
        .to_str()
        .expect("builtin.features should be valid UTF-8");
    let features: Vec<&str> = raw.split(',').map(str::trim).collect();
    println!("librdkafka builtin.features: {:?}", features);

    #[cfg(feature = "ssl")]
    assert!(
        features.contains(&"ssl"),
        "expected 'ssl' in builtin.features, got: {raw}"
    );
    #[cfg(all(
        not(feature = "ssl"),
        not(feature = "dynamic-linking"),
        not(feature = "static-linking")
    ))]
    assert!(
        !features.contains(&"ssl"),
        "unexpected 'ssl' in builtin.features without ssl feature, got: {raw}"
    );

    #[cfg(feature = "libz")]
    assert!(
        features.contains(&"gzip"),
        "expected 'gzip' in builtin.features, got: {raw}"
    );

    #[cfg(feature = "zstd")]
    assert!(
        features.contains(&"zstd"),
        "expected 'zstd' in builtin.features, got: {raw}"
    );
}
