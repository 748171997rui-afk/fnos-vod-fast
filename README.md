# 极速影视源聚合 · FastVod Hub (飞牛 NAS 原生 FPK)

面向 **飞牛 NAS（fnOS）** 的零依赖原生 Python 应用（无需 Docker，安装即用），完整移植了 Summer-Tv 的核心秒播与净化原理：

1. **真 1080P SPS 画质实测（`sps_parser.py`）**：直接解码首片 TS/MP4 中的 H.264 / HEVC SPS 真实像素宽高（内置纯 Python AES-128 CBC 头部解密，穿透伪装 PNG/GIF 头），彻底识破虚标 1080P 枪版。默认严格只保留真 1080P，Web 面板可一键放宽至 720P 兜底。
2. **HLS 强证据去插播广告（`hls_filter.py`）**：5 类强证据（`CUE-OUT..CUE-IN`、`# ppvod-ad-injected`、强广告路径前缀、多片时长指纹、`foreign` 非主目录短块）+ 15%/90s 双重安全熔断 + RFC 8216 §5.2 AES-128 隐式 IV 显式修复。
3. **首片流内存共享秒播（`warm_cache.py` + `/proxy/seg`）**：聚合探源时顺手把 `.m3u8`、16B AES Key 和首个正片分片预热进 NAS 内存共享流，播放器从局域网内存直接零重拉接管首片；后续分片客户端依然直连上游 CDN，不占用 NAS 上行带宽。
4. **本机质量学习与阶梯熔断（`db.py`）**：贝叶斯平滑成功率 × 速度系数 + 30 天半衰期衰减 + 连续失败阶梯熔断（30 分钟 → 3 小时 → 12 小时）。

## 打包与安装

```bash
python build_fpk.py
```

在飞牛 NAS「应用中心 → 手动安装」上传生成的 `dist/fnos-vod-fast-1.0.0.fpk`，默认端口 `18690`。

## 使用方式

1. 打开 Web 管理面板 `http://NAS_IP:18690`。
2. 添加自己的苹果 CMS 接口源，或批量导入 TVBox JSON/URL（也可一键导入精选内置源）。
3. 点击「立即全量筛选测速」等待筛选完成。
4. 复制面板顶部的 TVBox 订阅地址 `http://NAS_IP:18690/api/tvbox.json` 填入 TVBox / 影视仓即可。
