# cardo architecture diagram

[`cardo-architecture`](cardo-architecture.arris.json) ([png](cardo-architecture.png)) shows a whole kernel on one page: callers, the wire, the owner thread, typed graphs, modules and product code, Python programs, the effect authority, and what is kept on disk. Each card names the crate that owns it. It is current at protocol 3.12, and the root README shows it.

Not drawn: several owners in one kernel, joints between kernels, and long operations.

It is an editable Arris native. Edit it in place with the Arris client, deliver it, look at the picture and copy `cardo-architecture.preview/page.png` over `cardo-architecture.png`. `*.preview/` directories are untracked `arris deliver` output.
