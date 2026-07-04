"""自定义模型调用模块（天翼云 CTYun OpenAI 兼容接口）。

提供统一的模型调用接口，支持：
  - 单轮对话
  - 多轮对话
  - Stream / 非 Stream 模式

配置方式（按优先级）：
  1. 环境变量（适合生产环境）
  2. .env 文件（适合本地开发，参考 .env.example）
  3. 构造函数参数（适合临时测试）

用法：
    from src.custom_model import CustomModelClient

    client = CustomModelClient()
    reply = client.chat("你好，3.01+103.1等于多少")
    print(reply)
"""

from __future__ import annotations

import os
from openai import OpenAI
from openai import APIStatusError, APIError

# 尝试加载 .env 文件（优先使用 python-dotenv，失败则手动解析）
def _load_env_file():
    """加载 .env 文件到环境变量。"""
    # 方法1：尝试使用 python-dotenv
    try:
        from dotenv import load_dotenv
        load_dotenv()
        return
    except ImportError:
        pass
    
    # 方法2：手动解析 .env 文件
    env_file = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")
    if os.path.exists(env_file):
        with open(env_file, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" in line:
                    key, value = line.split("=", 1)
                    os.environ[key.strip()] = value.strip()

_load_env_file()

# 从环境变量读取配置（必须配置，无默认值）
CTYUN_BASE_URL = os.getenv("CTYUN_BASE_URL")
CTYUN_API_KEY = os.getenv("CTYUN_API_KEY")
CTYUN_MODEL_ID = os.getenv("CTYUN_MODEL_ID")

# 配置验证
if not CTYUN_BASE_URL or not CTYUN_API_KEY or not CTYUN_MODEL_ID:
    raise ValueError(
        "❌ 缺少必要配置！请选择以下任一方式配置：\n"
        "1. 设置环境变量：CTYUN_BASE_URL, CTYUN_API_KEY, CTYUN_MODEL_ID\n"
        "2. 在项目根目录创建 .env 文件（参考 .env.example）\n"
        "3. 在构造函数中传入参数：CustomModelClient(base_url=..., api_key=..., model_id=...)\n"
    )


class CustomModelClient:
    """天翼云自定义模型客户端（OpenAI 兼容）。"""

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model_id: str | None = None,
    ):
        self.base_url = base_url or CTYUN_BASE_URL
        self.api_key = api_key or CTYUN_API_KEY
        self.model_id = model_id or CTYUN_MODEL_ID
        self._client = OpenAI(base_url=self.base_url, api_key=self.api_key)

    # ------------------------------------------------------------------ 单轮
    def chat(
        self,
        prompt: str,
        stream: bool = False,
    ) -> str | generator:
        """单轮对话，返回模型回复文本或生成器。

        - stream=False：返回完整字符串
        - stream=True：返回生成器，逐块 yield 文本
        """
        return self.chat_messages(
            [{"role": "user", "content": prompt}],
            stream=stream,
        )

    # ------------------------------------------------------------ 多轮消息
    def chat_messages(
        self,
        messages: list[dict],
        stream: bool = False,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> str | generator:
        """多轮对话，传入 OpenAI 格式 messages。

        - stream=False：返回完整字符串
        - stream=True：返回生成器，逐块 yield 文本
        """
        kwargs: dict = {
            "model": self.model_id,
            "messages": messages,
            "stream": stream,
        }
        if temperature is not None:
            kwargs["temperature"] = temperature
        if max_tokens is not None:
            kwargs["max_tokens"] = max_tokens

        try:
            if not stream:
                res = self._client.chat.completions.create(**kwargs)
                return res.choices[0].message.content or ""

            # ----- stream 模式：返回生成器
            def _stream():
                res = self._client.chat.completions.create(**kwargs)
                for chunk in res:
                    delta = chunk.choices[0].delta.content
                    if delta:
                        yield delta

            return _stream()

        except APIStatusError as e:
            raise RuntimeError(
                f"APIStatusError: {e.status_code}, {e.message}"
            ) from e
        except APIError as e:
            raise RuntimeError(f"APIError: {e.body}") from e
        except Exception as e:
            raise RuntimeError(f"Exception: {e}") from e


# ---------------------------------------------------------------------------
# 命令行测试
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    client = CustomModelClient()
    test_prompt = "你好，3.01+103.1等于多少"
    print(f"Prompt: {test_prompt}")
    print("Reply: ", end="", flush=True)
    reply = client.chat(test_prompt)
    print(reply)
