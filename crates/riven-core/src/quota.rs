//! Provider quota budgeter (Phase 2, Dec 26 2026).
//! Premiumize fair-use refills ~100 points/day (~100 GB) to a cap; Dec 22
//! migration burned it to 100% and 297 titles became unplayable. Reserve
//! the tail of quota for playback/manual picks: background work
//! (migration/upgrade/link-rot) defers first, automatic new requests next,
//! manual/playback never deferred by the budgeter (provider hard quota
//! still applies via fallthrough).
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum JobClass { Manual, Playback, Auto, Background }
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum BudgetDecision { Allow, Defer }
pub const BACKGROUND_DEFER_AT: f64 = 0.85;
pub const AUTO_DEFER_AT: f64 = 0.92;
pub const RESERVE_FRACTION: f64 = 0.15;
/// Approx GB represented by one full fair-use bar (100 points/day refill,
/// ~1 point/GB). Estimate only, for dashboard accounting.
pub const FULL_BAR_GB: f64 = 100.0;
pub fn decide(limit_used: Option<f64>, blocked: bool, class: JobClass) -> BudgetDecision {
    if matches!(class, JobClass::Manual|JobClass::Playback) { return BudgetDecision::Allow; }
    if blocked { return BudgetDecision::Defer; }
    match limit_used {
        Some(u) if class==JobClass::Background && u>=BACKGROUND_DEFER_AT => BudgetDecision::Defer,
        Some(u) if class==JobClass::Auto && u>=AUTO_DEFER_AT => BudgetDecision::Defer,
        _ => BudgetDecision::Allow,
    }
}
pub fn budget_state(limit_used: Option<f64>, blocked: bool) -> &'static str {
    if blocked { return "blocked"; }
    match limit_used {
        Some(u) if u>=AUTO_DEFER_AT => "reserve-only",
        Some(u) if u>=BACKGROUND_DEFER_AT => "background-deferred",
        Some(_) => "open",
        None => "unknown",
    }
}
pub fn estimated_remaining_gb(limit_used: Option<f64>) -> Option<f64> {
    limit_used.map(|u| ((1.0-u.clamp(0.0,1.0))*FULL_BAR_GB*10.0).round()/10.0)
}
/// GB a job would burn against fair-use, for accounting/reserve checks.
pub fn job_gb(bytes: Option<i64>) -> Option<f64> { bytes.filter(|b|*b>0).map(|b| b as f64/1e9) }
pub fn fits_reserve(limit_used: Option<f64>, bytes: Option<i64>, class: JobClass) -> bool {
    if matches!(class, JobClass::Manual|JobClass::Playback) { return true; }
    match (estimated_remaining_gb(limit_used), job_gb(bytes)) {
        (Some(rem), Some(gb)) => gb <= (rem - RESERVE_FRACTION*FULL_BAR_GB).max(0.0),
        _ => decide(limit_used,false,class)==BudgetDecision::Allow,
    }
}
#[cfg(test)]
mod tests { use super::*;
 #[test] fn reserve_tail_for_manual() {
  assert_eq!(decide(Some(0.99),true,JobClass::Manual),BudgetDecision::Allow);
  assert_eq!(decide(Some(0.99),false,JobClass::Playback),BudgetDecision::Allow);
  assert_eq!(decide(Some(0.86),false,JobClass::Background),BudgetDecision::Defer);
  assert_eq!(decide(Some(0.86),false,JobClass::Auto),BudgetDecision::Allow);
  assert_eq!(decide(Some(0.93),false,JobClass::Auto),BudgetDecision::Defer);
  assert_eq!(decide(None,false,JobClass::Background),BudgetDecision::Allow);
  assert_eq!(budget_state(Some(0.846),false),"open");
  assert_eq!(estimated_remaining_gb(Some(0.846)),Some(15.4));
  assert!(!fits_reserve(Some(0.90),Some(20_000_000_000),JobClass::Background));
  assert!(fits_reserve(Some(0.90),Some(20_000_000_000),JobClass::Manual));
 }
}
