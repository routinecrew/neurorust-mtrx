// ============================================================
// RuleEngine — 조건 표현식 파서 + 평가 엔진
// ============================================================
// 지원 조건:
//   label == 'fire'
//   confidence > 0.8
//   zone == 'entrance'
//   count > 3
//   no_detection_sec > 5
//   && / || 조합
//
// 파서: 외부 의존성 없이 재귀 하강 파서(recursive descent) 직접 구현.

use std::collections::HashMap;
use std::time::Instant;

use crate::contracts::{ActionType, Detection, RuleConfig};

// ============================================================
// AST (Abstract Syntax Tree)
// ============================================================

#[derive(Clone, Debug)]
enum Expr {
    /// label == 'xxx'
    LabelEq(String),
    /// confidence > 0.x / confidence >= 0.x
    ConfidenceGt(f32),
    /// zone == 'xxx'
    ZoneEq(String),
    /// count > N (동일 라벨 N개 이상 동시 감지)
    CountGt(u32),
    /// no_detection_sec > N (N초간 감지 없음)
    NoDetectionSec(u32),
    /// expr && expr
    And(Box<Expr>, Box<Expr>),
    /// expr || expr
    Or(Box<Expr>, Box<Expr>),
}

// ============================================================
// Parser
// ============================================================

struct Parser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, pos: 0 }
    }

    fn parse(mut self) -> anyhow::Result<Expr> {
        let expr = self.parse_or()?;
        self.skip_whitespace();
        if self.pos < self.input.len() {
            anyhow::bail!(
                "unexpected trailing input at position {}: '{}'",
                self.pos,
                &self.input[self.pos..]
            );
        }
        Ok(expr)
    }

    fn parse_or(&mut self) -> anyhow::Result<Expr> {
        let mut left = self.parse_and()?;
        loop {
            self.skip_whitespace();
            if self.peek_str("||") {
                self.pos += 2;
                let right = self.parse_and()?;
                left = Expr::Or(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> anyhow::Result<Expr> {
        let mut left = self.parse_atom()?;
        loop {
            self.skip_whitespace();
            if self.peek_str("&&") {
                self.pos += 2;
                let right = self.parse_atom()?;
                left = Expr::And(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_atom(&mut self) -> anyhow::Result<Expr> {
        self.skip_whitespace();

        // Parenthesized expression
        if self.peek_char() == Some('(') {
            self.pos += 1;
            let expr = self.parse_or()?;
            self.skip_whitespace();
            if self.peek_char() != Some(')') {
                anyhow::bail!("expected ')' at position {}", self.pos);
            }
            self.pos += 1;
            return Ok(expr);
        }

        let ident = self.read_ident()?;
        self.skip_whitespace();

        match ident.as_str() {
            "label" => {
                self.expect_str("==")?;
                self.skip_whitespace();
                let value = self.read_string_literal()?;
                Ok(Expr::LabelEq(value))
            }
            "confidence" => {
                let op = self.read_comparison_op()?;
                self.skip_whitespace();
                let value = self.read_f32()?;
                match op.as_str() {
                    ">" | ">=" => Ok(Expr::ConfidenceGt(value)),
                    _ => anyhow::bail!("unsupported operator for confidence: {}", op),
                }
            }
            "zone" => {
                self.expect_str("==")?;
                self.skip_whitespace();
                let value = self.read_string_literal()?;
                Ok(Expr::ZoneEq(value))
            }
            "count" => {
                self.expect_str(">")?;
                self.skip_whitespace();
                let value = self.read_u32()?;
                Ok(Expr::CountGt(value))
            }
            "no_detection_sec" => {
                self.expect_str(">")?;
                self.skip_whitespace();
                let value = self.read_u32()?;
                Ok(Expr::NoDetectionSec(value))
            }
            _ => anyhow::bail!("unknown field: '{}'", ident),
        }
    }

    fn skip_whitespace(&mut self) {
        while self.pos < self.input.len()
            && self.input.as_bytes()[self.pos].is_ascii_whitespace()
        {
            self.pos += 1;
        }
    }

    fn peek_char(&self) -> Option<char> {
        self.input[self.pos..].chars().next()
    }

    fn peek_str(&self, s: &str) -> bool {
        self.input[self.pos..].starts_with(s)
    }

    fn expect_str(&mut self, s: &str) -> anyhow::Result<()> {
        self.skip_whitespace();
        if self.peek_str(s) {
            self.pos += s.len();
            Ok(())
        } else {
            anyhow::bail!(
                "expected '{}' at position {}, got '{}'",
                s,
                self.pos,
                &self.input[self.pos..self.pos + s.len().min(self.input.len() - self.pos)]
            );
        }
    }

    fn read_ident(&mut self) -> anyhow::Result<String> {
        let start = self.pos;
        while self.pos < self.input.len() {
            let ch = self.input.as_bytes()[self.pos];
            if ch.is_ascii_alphanumeric() || ch == b'_' {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == start {
            anyhow::bail!("expected identifier at position {}", self.pos);
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn read_comparison_op(&mut self) -> anyhow::Result<String> {
        self.skip_whitespace();
        let start = self.pos;
        if self.peek_str(">=") {
            self.pos += 2;
        } else if self.peek_str(">") {
            self.pos += 1;
        } else if self.peek_str("==") {
            self.pos += 2;
        } else {
            anyhow::bail!("expected comparison operator at position {}", self.pos);
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn read_string_literal(&mut self) -> anyhow::Result<String> {
        let quote = self.peek_char();
        if quote != Some('\'') && quote != Some('"') {
            anyhow::bail!("expected string literal at position {}", self.pos);
        }
        let quote = quote.expect("checked above");
        self.pos += 1;
        let start = self.pos;
        while self.pos < self.input.len() {
            if self.input.as_bytes()[self.pos] == quote as u8 {
                let value = self.input[start..self.pos].to_string();
                self.pos += 1;
                return Ok(value);
            }
            self.pos += 1;
        }
        anyhow::bail!("unterminated string literal starting at position {}", start - 1)
    }

    fn read_f32(&mut self) -> anyhow::Result<f32> {
        let start = self.pos;
        while self.pos < self.input.len() {
            let ch = self.input.as_bytes()[self.pos];
            if ch.is_ascii_digit() || ch == b'.' {
                self.pos += 1;
            } else {
                break;
            }
        }
        self.input[start..self.pos]
            .parse::<f32>()
            .map_err(|e| anyhow::anyhow!("invalid float at position {}: {}", start, e))
    }

    fn read_u32(&mut self) -> anyhow::Result<u32> {
        let start = self.pos;
        while self.pos < self.input.len() && self.input.as_bytes()[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        self.input[start..self.pos]
            .parse::<u32>()
            .map_err(|e| anyhow::anyhow!("invalid integer at position {}: {}", start, e))
    }
}

// ============================================================
// Compiled Rule
// ============================================================

#[derive(Clone, Debug)]
struct CompiledRule {
    expr: Expr,
    action: ActionType,
    cooldown_sec: u32,
}

// ============================================================
// Evaluation Context
// ============================================================

/// 룰 평가를 위한 컨텍스트 — Detection 목록과 상태 정보를 포함
pub struct EvalContext<'a> {
    pub detections: &'a [Detection],
    pub no_detection_elapsed_sec: f64,
}

// ============================================================
// RuleEngine
// ============================================================

/// 감지 결과를 룰 조건으로 평가하고, 매칭된 액션을 반환하는 엔진
pub struct RuleEngine {
    rules: Vec<CompiledRule>,
    last_fired: HashMap<usize, Instant>,
}

impl RuleEngine {
    /// RuleConfig 목록에서 RuleEngine 생성
    ///
    /// 파싱 실패 시 에러 반환
    pub fn new(configs: &[RuleConfig]) -> anyhow::Result<Self> {
        let mut rules = Vec::with_capacity(configs.len());
        for config in configs {
            let expr = Parser::new(&config.condition).parse()?;
            rules.push(CompiledRule {
                expr,
                action: config.action.clone(),
                cooldown_sec: config.cooldown_sec.unwrap_or(0),
            });
        }
        Ok(Self {
            rules,
            last_fired: HashMap::new(),
        })
    }

    /// 감지 결과를 평가하여 트리거된 액션 목록 반환
    ///
    /// 쿨다운 중인 룰은 건너뛴다.
    pub fn evaluate(&mut self, ctx: &EvalContext<'_>) -> Vec<ActionType> {
        let now = Instant::now();
        let mut triggered = Vec::new();

        for (idx, rule) in self.rules.iter().enumerate() {
            // 쿨다운 체크
            if rule.cooldown_sec > 0 {
                if let Some(last) = self.last_fired.get(&idx) {
                    if now.duration_since(*last).as_secs() < u64::from(rule.cooldown_sec) {
                        continue;
                    }
                }
            }

            if Self::eval_expr(&rule.expr, ctx) {
                self.last_fired.insert(idx, now);
                triggered.push(rule.action.clone());
            }
        }

        triggered
    }

    fn eval_expr(expr: &Expr, ctx: &EvalContext<'_>) -> bool {
        match expr {
            Expr::LabelEq(label) => {
                ctx.detections.iter().any(|d| d.label == *label)
            }
            Expr::ConfidenceGt(threshold) => {
                ctx.detections.iter().any(|d| d.confidence > *threshold)
            }
            Expr::ZoneEq(zone) => {
                ctx.detections.iter().any(|d| {
                    d.zone.as_deref() == Some(zone.as_str())
                })
            }
            Expr::CountGt(n) => {
                // 가장 많이 감지된 라벨의 count가 n 초과인지
                let mut counts: HashMap<&str, u32> = HashMap::new();
                for d in ctx.detections {
                    *counts.entry(&d.label).or_insert(0) += 1;
                }
                counts.values().any(|&c| c > *n)
            }
            Expr::NoDetectionSec(n) => {
                ctx.detections.is_empty()
                    && ctx.no_detection_elapsed_sec > f64::from(*n)
            }
            Expr::And(left, right) => {
                Self::eval_expr(left, ctx) && Self::eval_expr(right, ctx)
            }
            Expr::Or(left, right) => {
                Self::eval_expr(left, ctx) || Self::eval_expr(right, ctx)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::BoundingBox;

    fn person_detection(confidence: f32, zone: Option<&str>) -> Detection {
        Detection {
            label: "person".to_string(),
            confidence,
            bbox: BoundingBox {
                x: 0.2,
                y: 0.3,
                width: 0.15,
                height: 0.4,
            },
            zone: zone.map(|s| s.to_string()),
        }
    }

    fn fire_detection(confidence: f32) -> Detection {
        Detection {
            label: "fire".to_string(),
            confidence,
            bbox: BoundingBox {
                x: 0.5,
                y: 0.5,
                width: 0.2,
                height: 0.2,
            },
            zone: None,
        }
    }

    // ---- Parser tests ----

    #[test]
    fn parse_label_eq() {
        let expr = Parser::new("label == 'fire'").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_confidence_gt() {
        let expr = Parser::new("confidence > 0.8").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_zone_eq() {
        let expr = Parser::new("zone == 'entrance'").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_count_gt() {
        let expr = Parser::new("count > 3").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_no_detection_sec() {
        let expr = Parser::new("no_detection_sec > 5").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_and_expression() {
        let expr = Parser::new("label == 'fire' && confidence > 0.8").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_or_expression() {
        let expr = Parser::new("label == 'fire' || label == 'smoke'").parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_complex_expression() {
        let expr = Parser::new(
            "label == 'person' && confidence > 0.5 && zone == 'entrance'"
        ).parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_parenthesized_expression() {
        let expr = Parser::new(
            "(label == 'fire' || label == 'smoke') && confidence > 0.7"
        ).parse();
        assert!(expr.is_ok());
    }

    #[test]
    fn parse_invalid_field() {
        let expr = Parser::new("unknown == 'x'").parse();
        assert!(expr.is_err());
    }

    #[test]
    fn parse_double_quoted_string() {
        let expr = Parser::new("label == \"fire\"").parse();
        assert!(expr.is_ok());
    }

    // ---- RuleEngine evaluation tests ----

    #[test]
    fn eval_label_match() {
        let rules = vec![RuleConfig {
            condition: "label == 'person'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        let detections = vec![person_detection(0.9, None)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        let actions = engine.evaluate(&ctx);
        assert_eq!(actions.len(), 1);
    }

    #[test]
    fn eval_label_no_match() {
        let rules = vec![RuleConfig {
            condition: "label == 'car'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        let detections = vec![person_detection(0.9, None)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        let actions = engine.evaluate(&ctx);
        assert!(actions.is_empty());
    }

    #[test]
    fn eval_confidence_threshold() {
        let rules = vec![RuleConfig {
            condition: "label == 'fire' && confidence > 0.8".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        // Below threshold
        let detections = vec![fire_detection(0.7)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert!(engine.evaluate(&ctx).is_empty());

        // Above threshold
        let detections = vec![fire_detection(0.9)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert_eq!(engine.evaluate(&ctx).len(), 1);
    }

    #[test]
    fn eval_zone_match() {
        let rules = vec![RuleConfig {
            condition: "zone == 'entrance'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        let detections = vec![person_detection(0.9, Some("entrance"))];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert_eq!(engine.evaluate(&ctx).len(), 1);

        let detections = vec![person_detection(0.9, Some("parking"))];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert!(engine.evaluate(&ctx).is_empty());
    }

    #[test]
    fn eval_count_gt() {
        let rules = vec![RuleConfig {
            condition: "count > 2".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        // 2 detections — not > 2
        let detections = vec![
            person_detection(0.9, None),
            person_detection(0.8, None),
        ];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert!(engine.evaluate(&ctx).is_empty());

        // 3 detections — > 2
        let detections = vec![
            person_detection(0.9, None),
            person_detection(0.8, None),
            person_detection(0.7, None),
        ];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert_eq!(engine.evaluate(&ctx).len(), 1);
    }

    #[test]
    fn eval_no_detection_sec() {
        let rules = vec![RuleConfig {
            condition: "no_detection_sec > 5".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        // 아직 5초 안 됨
        let ctx = EvalContext {
            detections: &[],
            no_detection_elapsed_sec: 3.0,
        };
        assert!(engine.evaluate(&ctx).is_empty());

        // 5초 초과
        let ctx = EvalContext {
            detections: &[],
            no_detection_elapsed_sec: 6.0,
        };
        assert_eq!(engine.evaluate(&ctx).len(), 1);

        // 감지가 있으면 발동 안 됨
        let detections = vec![person_detection(0.9, None)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 10.0,
        };
        assert!(engine.evaluate(&ctx).is_empty());
    }

    #[test]
    fn eval_or_expression() {
        let rules = vec![RuleConfig {
            condition: "label == 'fire' || label == 'smoke'".to_string(),
            action: ActionType::Log,
            cooldown_sec: None,
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        let detections = vec![fire_detection(0.9)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        assert_eq!(engine.evaluate(&ctx).len(), 1);
    }

    #[test]
    fn cooldown_prevents_refiring() {
        let rules = vec![RuleConfig {
            condition: "label == 'person'".to_string(),
            action: ActionType::Log,
            cooldown_sec: Some(30),
        }];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        let detections = vec![person_detection(0.9, None)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };

        // 1st evaluation: fires
        assert_eq!(engine.evaluate(&ctx).len(), 1);

        // 2nd evaluation (within cooldown): does not fire
        assert!(engine.evaluate(&ctx).is_empty());
    }

    #[test]
    fn multiple_rules_evaluate_independently() {
        let rules = vec![
            RuleConfig {
                condition: "label == 'person'".to_string(),
                action: ActionType::Log,
                cooldown_sec: None,
            },
            RuleConfig {
                condition: "label == 'fire'".to_string(),
                action: ActionType::RecordStart,
                cooldown_sec: None,
            },
        ];
        let mut engine = RuleEngine::new(&rules).expect("parse should succeed");

        // Only person detected
        let detections = vec![person_detection(0.9, None)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        let actions = engine.evaluate(&ctx);
        assert_eq!(actions.len(), 1);

        // Both detected
        let detections = vec![person_detection(0.9, None), fire_detection(0.95)];
        let ctx = EvalContext {
            detections: &detections,
            no_detection_elapsed_sec: 0.0,
        };
        let actions = engine.evaluate(&ctx);
        assert_eq!(actions.len(), 2);
    }
}
