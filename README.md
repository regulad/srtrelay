<!-- LTeX: dictionary+=srtrelay -->
<!-- LTeX: dictionary+=voc -->
# regulad/srtrelay: build branch

<!-- LTeX: rules-=VERB_APOSTROPHE_S -->
This branch holds only the build pipeline. The source is on the other
branches:

- `feat/sync` is the branch of voc/srtrelay#94, which aligns published streams
  by their MISB ST 0604 time stamps. The pipeline builds it by default.
- `main` is upstream's `main`.

[The workflow](.github/workflows/build.yml) builds with upstream's own
`Makefile`, in its Nix dev shell, and `Dockerfile`, untouched, for
`linux/amd64` and `linux/arm64`.
Every run keeps the binaries as its artifacts. A push to this branch builds
`feat/sync` and publishes nothing; a manual run of **Build** takes any source
ref, and publishes on request:
<!-- LTeX: rules#=VERB_APOSTROPHE_S -->

- `push`: the image, as `ghcr.io/regulad/srtrelay:<full source commit>`;
- `release`: the binaries, as a prerelease named `srtrelay-<git describe>`.

Upstream: <https://github.com/voc/srtrelay>
