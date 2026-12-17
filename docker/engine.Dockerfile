# The engine binary alone, for service images to copy in
# (COPY --from=ghcr.io/phlohouse/phlo-transform-engine:<commit> /phlo-transform ...).
# The binary is built on manylinux_2_28, so it runs on any glibc 2.28+ image.
FROM scratch
ARG TARGETARCH
COPY dist/${TARGETARCH}/phlo-transform /phlo-transform
