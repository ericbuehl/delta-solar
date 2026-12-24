//! Delta command framing/units ported from jat255/solar-inverter-datalogger.

const FIELDS: &[(&str, &[u8; 2], f64)] = &[
    ("DailyEnergy", &[21, 45], 1000.0),
    ("Power", &[51, 4], 1000.0),
    ("ACVoltage", &[51, 1], 1.0),
    ("ACFrequency", &[51, 2], 100.0),
    ("ACCurrent", &[51, 3], 10.0),
    ("PV1Voltage", &[28, 1], 1.0),
    ("PV1Current", &[28, 2], 10.0),
    ("PV2Voltage", &[36, 1], 1.0),
    ("PV2Current", &[36, 2], 10.0),
    ("PV3Voltage", &[44, 1], 1.0),
    ("PV3Current", &[44, 2], 10.0),
    ("PV4Voltage", &[48, 1], 1.0),
    ("PV4Current", &[48, 2], 10.0),
];

// The setup exchange runs only on fresh connections. Never replay the captured clock writes.
const SETUP: &[&[u8]] = &[&[0, 9], &[120, 5], &[100, 253, 25, 132]];
pub const ACCESS_PACKET: &[u8] = &[1, 101, 180, 52, 0, 1, 234, 60];

pub struct Command {
    pub payload: &'static [u8],
    pub field: Option<(&'static str, f64)>,
}

pub fn commands(reused: bool) -> impl Iterator<Item = Command> {
    let setup: &[_] = if reused { &[] } else { SETUP };
    let measurements = FIELDS.iter().map(|&(name, payload, scale)| Command {
        payload,
        field: Some((name, scale)),
    });
    setup
        .iter()
        .map(|&payload| Command {
            payload,
            field: None,
        })
        .chain(measurements.clone())
        .chain(measurements)
}

pub fn crc(bytes: &[u8]) -> u16 {
    let mut crc = 0u16;
    for byte in bytes.iter().skip(1) {
        crc ^= u16::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xa001
            } else {
                crc >> 1
            };
        }
    }
    crc
}

impl Command {
    pub fn frame(&self) -> Vec<u8> {
        let payload = self.payload;
        let len = u8::try_from(payload.len()).expect("Delta payload fits in one byte");
        let mut bytes = Vec::with_capacity(payload.len() + 7);
        bytes.extend([2, 5, 1, len]);
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&crc(&bytes).to_le_bytes());
        bytes.push(3);
        bytes
    }
}

#[derive(Default)]
pub struct Decoder(Vec<u8>);

#[derive(Debug, PartialEq, Eq)]
pub struct Reply {
    pub id: [u8; 2],
    pub value: Option<i64>,
}

impl Decoder {
    // Walk the buffer once, leaving any trailing partial frame for the next notification.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Reply> {
        self.0.extend_from_slice(bytes);
        let mut replies = Vec::new();
        let mut remaining = self.0.as_slice();
        while remaining.len() >= 4 {
            let [2, 6 | 21, 1, len @ 2..=u8::MAX, ..] = remaining else {
                remaining = &remaining[1..];
                continue;
            };
            let size = usize::from(*len) + 7;
            let Some(frame) = remaining.get(..size) else {
                break;
            };
            let (body, trailer) = frame.split_at(size - 3);
            if trailer[2] != 3 || crc(body) != u16::from_le_bytes([trailer[0], trailer[1]]) {
                remaining = &remaining[1..];
                continue;
            }
            replies.push(Reply {
                id: [body[4], body[5]],
                value: if body[1] == 6 {
                    value(&body[6..])
                } else {
                    None
                },
            });
            remaining = &remaining[size..];
        }
        self.0.drain(..self.0.len() - remaining.len());
        replies
    }
}

// Two-byte readings are signed. Shorter and wider readings are zero-padded.
fn value(data: &[u8]) -> Option<i64> {
    match data {
        [high, low] => Some(i64::from(i16::from_be_bytes([*high, *low]))),
        [] => None,
        _ if data.len() <= 8 => {
            let mut bytes = [0; 8];
            bytes[8 - data.len()..].copy_from_slice(data);
            Some(i64::from_be_bytes(bytes))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_precedes_two_passes_only_on_a_fresh_connection() {
        let fresh: Vec<_> = commands(false).map(|c| c.payload).collect();
        let reused: Vec<_> = commands(true).map(|c| c.payload).collect();
        assert_eq!(&fresh[..3], [&[0, 9][..], &[120, 5], &[100, 253, 25, 132]]);
        assert_eq!(&fresh[3..], reused);
        assert_eq!(reused.len(), 26);
        assert_eq!(&reused[..13], &reused[13..]);
    }

    #[test]
    fn captured_power_command_and_response() {
        let power = commands(true).nth(1).unwrap();
        assert_eq!(power.frame(), [2, 5, 1, 2, 51, 4, 121, 15, 3]);
        let frame = [2, 6, 1, 4, 51, 4, 7, 39, 154, 190, 3];
        let mut decoder = Decoder::default();
        assert!(decoder.push(&frame[..5]).is_empty());
        assert_eq!(
            decoder.push(&frame[5..]),
            [Reply {
                id: [51, 4],
                value: Some(1831)
            }]
        );
        let mut corrupt = frame;
        corrupt[6] ^= 1;
        assert!(decoder.push(&corrupt).is_empty());
        assert_eq!(decoder.push(&frame).len(), 1);
    }

    #[test]
    fn resyncs_after_noise_and_keeps_an_incomplete_next_frame() {
        let power = [2, 6, 1, 4, 51, 4, 7, 39, 154, 190, 3];
        let unsupported = [2, 21, 1, 2, 48, 1, 120, 63, 3];
        let mut decoder = Decoder::default();
        let data = [&[9, 2, 6, 1, 0][..], &power, &unsupported, &power[..4]].concat();
        assert_eq!(
            decoder.push(&data),
            [
                Reply {
                    id: [51, 4],
                    value: Some(1831)
                },
                Reply {
                    id: [48, 1],
                    value: None
                },
            ]
        );
        assert_eq!(decoder.push(&power[4..])[0].value, Some(1831));
    }

    #[test]
    fn signed_and_variable_width_values() {
        assert_eq!(value(&[0, 0]), Some(0));
        assert_eq!(value(&[255, 255]), Some(-1));
        assert_eq!(value(&[255]), Some(255));
        assert_eq!(value(&[1, 0, 1]), Some(65_537));
        assert_eq!(value(&[]), None);
        assert_eq!(value(&[0; 9]), None);
    }
}
