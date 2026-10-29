# 内置字体

- `NotoSansSC-Regular.otf`
  - Noto Sans SC Regular（`Sans/SubsetOTF/SC/NotoSansSC-Regular.otf`，源码仓库 notofonts/noto-cjk）
  - **未做子集化**：30,890 个字符，含基础汉字 20,976、扩展 A 6,582、扩展 B 54；
    用户自建梗里出现的生僻字（如「龘」「犇」「㐀」「𰻝」）都能正常显示
  - 许可：SIL Open Font License 1.1，全文见 `LICENSE-NotoSansCJK.txt`
  - 体积：8,331,336 B。AstrBot 插件市场 zip 上限 16MB
    （<https://docs.astrbot.app/dev/star/plugin-publish>），当前 zip 约 12.3MB，留了余量
  - 只有常规面：粗体由 `_draw_text()` 用 1px 描边模拟，各平台渲染一致
  - 不含 emoji（CJK 字体都不含），卡片里的 emoji 会显示为方框
