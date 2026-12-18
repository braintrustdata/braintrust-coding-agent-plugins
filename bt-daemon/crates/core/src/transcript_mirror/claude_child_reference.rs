#[derive(serde::Deserialize)]
pub struct ClaudeChildReference {
    pub path: String,
    pub through: Option<u64>,
}
