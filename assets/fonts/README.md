# 内置字体

- `NotoSansSC-Regular-subset.otf` / `NotoSansSC-Bold-subset.otf`
  - 来源：Noto Sans CJK（https://github.com/googlefonts/noto-cjk），SC 面抽取后按字符集裁剪
  - 许可：SIL Open Font License 1.1，全文见 `LICENSE-NotoSansCJK.txt`
  - 裁剪范围：词库 `title/tags/usage/origin/other` 出现过的全部字符 + 插件界面文案 + ASCII 可见字符（共 4550 个）。
    这样插件包只多约 3.9 MB，而不是整份 19 MB 的 CJK 字体。
  - 卡片只渲染这些字段；如果词库里出现了裁剪集之外的生僻字，会回退到系统字体，再不行才用 PIL 默认字体。
