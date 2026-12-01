//! IEEE CRC-32, covering each serialized journal record.
pub fn hash(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in bytes {
        crc = (crc >> 8) ^ TABLE[((crc as u8) ^ byte) as usize];
    }
    !crc
}
const TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = (c >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(c & 1)));
            bit += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};
#[test]
fn standard_check_vector() {
    assert_eq!(hash(b"123456789"), 0xcbf4_3926);
}
