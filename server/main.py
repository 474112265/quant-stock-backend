"""量化选股平台 - Python 后端入口(单命令启动)"""
import os
import sys
from pathlib import Path

# 把 server 目录加入 sys.path,以便 from app import ...
sys.path.insert(0, str(Path(__file__).parent))

import uvicorn  # noqa: E402
from app import app  # noqa: E402

# 前端构建产物路径(生产模式)
STATIC_DIR = Path(__file__).parent.parent / "dist"

if os.environ.get("NODE_ENV") == "production" and STATIC_DIR.exists():
    from fastapi.staticfiles import StaticFiles  # noqa: E402
    from fastapi.responses import FileResponse  # noqa: E402

    # 静态资源挂载
    app.mount("/assets", StaticFiles(directory=STATIC_DIR / "assets"), name="assets")

    @app.get("/{full_path:path}")
    async def spa_fallback(full_path: str):
        """SPA 前端 history 路由 fallback"""
        # 不拦截 /api /ws
        if full_path.startswith(("api/", "ws/")):
            return {"detail": "Not Found"}
        index_file = STATIC_DIR / "index.html"
        if index_file.exists():
            return FileResponse(index_file)
        return {"detail": "Not Found"}


if __name__ == "__main__":
    uvicorn.run(
        "server.main:app",
        host="0.0.0.0",
        port=3001,
        reload=os.environ.get("NODE_ENV") != "production",
        log_level="info",
    )
