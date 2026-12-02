use std::path::Path;

const MAX_PREFIX_BYTES: usize = 4096;

pub fn validate(template: &str) -> Result<(), String> {
    if template.len() > MAX_PREFIX_BYTES {
        return Err(format!("prefix must not exceed {MAX_PREFIX_BYTES} bytes"));
    }

    let mut chars = template.chars().peekable();
    while let Some(char) = chars.next() {
        match char {
            '{' => {
                if chars.peek() == Some(&'{') {
                    chars.next();
                    continue;
                }
                let mut name = String::new();
                let mut closed = false;
                for inner in chars.by_ref() {
                    if inner == '}' {
                        closed = true;
                        break;
                    }
                    if inner == '{' {
                        return Err("nested '{' in prefix".into());
                    }
                    name.push(inner);
                }
                if !closed {
                    return Err("unclosed '{' in prefix".into());
                }
                match name.as_str() {
                    "path" | "file_name" => {}
                    other => return Err(format!("unknown prefix variable {other:?}")),
                }
            }
            '}' => {
                if chars.peek() == Some(&'}') {
                    chars.next();
                    continue;
                }
                return Err("unmatched '}' in prefix".into());
            }
            _ => {}
        }
    }
    Ok(())
}

pub fn render(template: &str, path: &Path) -> String {
    let path_text = path.to_string_lossy();
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.as_os_str().to_string_lossy().into_owned());

    let mut output = String::with_capacity(template.len() + path_text.len());
    let mut chars = template.chars().peekable();

    while let Some(char) = chars.next() {
        match char {
            '{' => {
                if chars.peek() == Some(&'{') {
                    chars.next();
                    output.push('{');
                    continue;
                }
                let mut name = String::new();
                for inner in chars.by_ref() {
                    if inner == '}' {
                        break;
                    }
                    name.push(inner);
                }
                match name.as_str() {
                    "path" => output.push_str(&path_text),
                    "file_name" => output.push_str(&file_name),
                    _ => {}
                }
            }
            '}' => {
                if chars.peek() == Some(&'}') {
                    chars.next();
                    output.push('}');
                }
            }
            char => output.push(char),
        }
    }

    let output: String = output.chars().filter(|char| !char.is_control()).collect();
    truncate_on_char_boundary(output, MAX_PREFIX_BYTES)
}

fn truncate_on_char_boundary(mut text: String, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}
