//! Template rendering with minijinja (Jinja2 syntax): `Xin chào {{ name }}, mã OTP: {{ code }}`

use anyhow::{Result, anyhow};
use minijinja::{AutoEscape, Environment, UndefinedBehavior, Value as JValue};
use serde_json::Value;

fn build_env(html: bool) -> Environment<'static> {
    let mut env = Environment::new();
    // A missing variable is an error: never send "Your OTP is " with an empty code.
    env.set_undefined_behavior(UndefinedBehavior::Strict);
    env.set_auto_escape_callback(move |_| if html { AutoEscape::Html } else { AutoEscape::None });
    // minijinja's HTML escaping also turns "/" into "&#x2f;", which looks wrong in previews and in
    // clients that do not decode hex entities. Escape only what HTML needs.
    env.set_formatter(|out, state, value| {
        if matches!(state.auto_escape(), AutoEscape::Html)
            && !value.is_safe()
            && let Some(s) = value.as_str()
        {
            return out
                .write_str(&escape_html(s))
                .map_err(|_| minijinja::Error::new(minijinja::ErrorKind::WriteFailure, "write failed"));
        }
        minijinja::escape_formatter(out, state, value)
    });
    env.add_filter("money", money);
    env.add_filter("mask", mask);
    env
}

fn escape_html(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => o.push_str("&amp;"),
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '"' => o.push_str("&quot;"),
            '\'' => o.push_str("&#39;"),
            _ => o.push(c),
        }
    }
    o
}

/// `{{ 1500000 | money }}` -> `1.500.000`
fn money(v: JValue) -> String {
    let n: i64 = if let Some(i) = v.as_i64() {
        i
    } else {
        v.to_string().trim().parse::<f64>().map(|f| f.round() as i64).unwrap_or(0)
    };
    let s = n.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push('.');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

/// `{{ "0912345678" | mask }}` -> `******5678`
fn mask(v: String) -> String {
    let chars: Vec<char> = v.chars().collect();
    let keep = 4.min(chars.len());
    let hidden = chars.len() - keep;
    "*".repeat(hidden) + &chars[hidden..].iter().collect::<String>()
}

pub fn render_str(source: &str, data: &Value, html: bool) -> Result<String> {
    let env = build_env(html);
    env.render_str(source, JValue::from_serialize(data))
        .map_err(|e| anyhow!("template error: {e}"))
}

/// Check the syntax of a template without data.
pub fn validate(source: &str) -> Result<()> {
    let env = build_env(false);
    env.template_from_str(source)
        .map(|_| ())
        .map_err(|e| anyhow!("template syntax error: {e}"))
}

#[derive(Debug, Clone)]
pub struct Rendered {
    pub subject: Option<String>,
    pub body: String,
}

pub fn render(subject: Option<&str>, body: &str, format: &str, data: &Value) -> Result<Rendered> {
    let html = format == "html";
    let subject = match subject {
        Some(s) if !s.trim().is_empty() => Some(render_str(s, data, false)?),
        _ => None,
    };
    Ok(Rendered { subject, body: render_str(body, data, html)? })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn renders() {
        let r = render(
            Some("OTP {{ code }}"),
            "Xin chào {{ name }}, số dư {{ amount|money }}đ, TK {{ acc|mask }}",
            "text",
            &json!({"code":"1234","name":"An","amount":1500000,"acc":"0123456789"}),
        )
        .unwrap();
        assert_eq!(r.subject.unwrap(), "OTP 1234");
        assert_eq!(r.body, "Xin chào An, số dư 1.500.000đ, TK ******6789");
    }

    #[test]
    fn strict_missing_var() {
        assert!(render(None, "code {{ code }}", "text", &json!({})).is_err());
    }

    #[test]
    fn html_escape() {
        let r = render(None, "<b>{{ x }}</b>", "html", &json!({"x":"<script>"})).unwrap();
        assert_eq!(r.body, "<b>&lt;script&gt;</b>");
        let r = render(None, "{{ d }} {{ n }}", "html", &json!({"d":"21/12/2026 A&B \"q\"", "n": 5})).unwrap();
        assert_eq!(r.body, "21/12/2026 A&amp;B &quot;q&quot; 5");
    }

    #[test]
    fn money_negative() {
        assert_eq!(money(JValue::from(-1234567)), "-1.234.567");
        assert_eq!(money(JValue::from(999)), "999");
    }
}
