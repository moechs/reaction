pub struct NormalizedLine {
    pub text: String,
    pub truncated: bool,
}

pub fn normalize(
    bytes: &[u8],
    max_line_bytes: usize,
    strip_cr: bool,
    strip_ansi: bool,
) -> NormalizedLine {
    let mut slice = bytes;
    if strip_cr && slice.last() == Some(&b'\r') {
        slice = &slice[..slice.len() - 1];
    }

    let mut text: String = String::from_utf8_lossy(slice)
        .chars()
        .filter(|char| *char != '\u{fffd}')
        .collect();

    if strip_ansi {
        text = strip_ansi_escapes(&text);
    }

    if text.len() <= max_line_bytes {
        return NormalizedLine {
            text,
            truncated: false,
        };
    }

    let mut truncated_text = String::with_capacity(max_line_bytes);
    for char in text.chars() {
        if truncated_text.len() + char.len_utf8() > max_line_bytes {
            break;
        }
        truncated_text.push(char);
    }

    NormalizedLine {
        text: truncated_text,
        truncated: true,
    }
}

fn strip_ansi_escapes(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(char) = chars.next() {
        if char != '\u{1b}' {
            output.push(char);
            continue;
        }

        match chars.peek().copied() {
            Some('[') => {
                chars.next();
                for sequence_char in chars.by_ref() {
                    if ('@'..='~').contains(&sequence_char) {
                        break;
                    }
                }
            }
            Some(']') => {
                chars.next();
                while let Some(sequence_char) = chars.next() {
                    if sequence_char == '\u{7}' {
                        break;
                    }
                    if sequence_char == '\u{1b}' && chars.peek() == Some(&'\\') {
                        chars.next();
                        break;
                    }
                }
            }
            Some(next) if ('@'..='_').contains(&next) => {
                chars.next();
            }
            _ => {}
        }
    }

    output
}
