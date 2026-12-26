//! Discord progress activity labels and supervisor HTTP preview client.
mod http;
pub use http::{DiscordPreview, PreviewHttp, ThreadRenameOutcome};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity {
    Received,
    Working,
    Thinking,
    Reading,
    Searching,
    Running,
    StepDone,
    StepFailed,
    Writing,
    Added,
    Stopping,
    Stopped,
    Generated,
    Unconfirmed,
}

impl Activity {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Received => "已收到，正在连接",
            Self::Working => "正在处理",
            Self::Thinking => "正在思考",
            Self::Reading => "正在查看文件",
            Self::Searching => "正在查找资料",
            Self::Running => "正在运行工具",
            Self::StepDone => "这一步已完成",
            Self::StepFailed => "有一步操作没有成功",
            Self::Writing => "正在整理回复",
            Self::Added => "已收到补充要求",
            Self::Stopping => "正在停止",
            Self::Stopped => "已停止",
            Self::Generated => "回复已生成",
            Self::Unconfirmed => "本轮结果尚未确认，请先核对，避免重复执行",
        }
    }
}
