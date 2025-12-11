#[derive(Clone, Debug)]
pub struct CommentRecord {
    pub body: String,
    pub handle: String,
    pub unix_time: i64,
    pub service: String,
}
