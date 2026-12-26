//! Unified identity/quality gate (Phase 2). One verdict function for the
//! rules that previously lived scattered: AI-upscale/HFR ban, English
//! audio requirement, episode identity. Sequel/year identity stays in
//! helpers::select_movie_file (inner-file check at persist); this gate is
//! the candidate-level pre-commit check so banned releases never walk.
use riven_rank::ParsedData;
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum GateReject { AiUpscaleOrHfr, NoEnglishAudio, EpisodeMismatch }
impl GateReject { pub fn as_str(&self)->&'static str{match self{Self::AiUpscaleOrHfr=>"ai-upscale",Self::NoEnglishAudio=>"no-english-audio",Self::EpisodeMismatch=>"episode-mismatch"}} }

fn has_token(title:&str, tokens:&[&str])->bool{
 let norm: String = title.chars().map(|c| if c.is_alphanumeric(){c.to_ascii_lowercase()}else{' '}).collect();
 let words: Vec<&str>=norm.split_whitespace().collect();
 tokens.iter().any(|t|{
   let parts:Vec<&str>=t.split_whitespace().collect();
   words.windows(parts.len()).any(|w|w==parts.as_slice())
 })
}
pub fn is_ai_or_hfr(parsed:&ParsedData)->bool{
 parsed.upscaled || has_token(&parsed.raw_title,&["ai upscale","ai upscaled","ai enhanced","upscaled","60fps","60 fps","hfr","high frame rate","120fps"])
}
/// English audio: explicit non-English-only language list rejects; unknown
/// (empty) passes here and is proven post-landing by replacement verifier,
/// so foreign titles with unparsed language are not starved.
pub fn english_audio_ok(parsed:&ParsedData)->bool{
 if parsed.languages.is_empty(){return true;}
 parsed.languages.iter().any(|l| matches!(l.to_ascii_lowercase().as_str(),"en"|"eng"|"english"))
}
pub fn episode_identity_ok(parsed:&ParsedData, season:Option<i32>, episode:Option<i32>)->bool{
 // Pack candidates (no single episode) pass; single-episode candidates must name this episode.
 if let (Some(s),Some(e))=(season,episode){
   if parsed.episodes.len()==1 {
     let season_ok=parsed.seasons.is_empty()||parsed.seasons.contains(&s);
     return season_ok && parsed.episodes[0]==e;
   }
 }
 true
}
pub fn gate(parsed:&ParsedData, season:Option<i32>, episode:Option<i32>)->Result<(),GateReject>{
 if is_ai_or_hfr(parsed){return Err(GateReject::AiUpscaleOrHfr);}
 if !english_audio_ok(parsed){return Err(GateReject::NoEnglishAudio);}
 if !episode_identity_ok(parsed,season,episode){return Err(GateReject::EpisodeMismatch);}
 Ok(())
}
#[cfg(test)]
mod tests{use super::*;
 fn p(title:&str)->ParsedData{let mut d=riven_rank::parse(title);d.raw_title=title.into();d}
 #[test] fn gate_rejects_ai_hfr_nonenglish_wrong_episode(){
  assert_eq!(gate(&p("Show.S01E02.AI.Upscaled.1080p.WEB-DL"),Some(1),Some(2)),Err(GateReject::AiUpscaleOrHfr));
  assert_eq!(gate(&p("Movie.2024.2160p.60fps.WEB-DL"),None,None),Err(GateReject::AiUpscaleOrHfr));
  let mut d=p("Movie.2024.1080p.WEB-DL");d.languages=vec!["hi".into()];assert_eq!(gate(&d,None,None),Err(GateReject::NoEnglishAudio));
  d.languages=vec!["hi".into(),"en".into()];assert!(gate(&d,None,None).is_ok());
  d.languages=vec![];assert!(gate(&d,None,None).is_ok());
  assert_eq!(gate(&p("Show.S01E03.1080p.WEB-DL"),Some(1),Some(2)),Err(GateReject::EpisodeMismatch));
  assert!(gate(&p("Show.S01.1080p.WEB-DL"),Some(1),Some(2)).is_ok());
  assert!(gate(&p("Show.S01E02.1080p.WEB-DL.DDP5.1"),Some(1),Some(2)).is_ok());
 }
}
