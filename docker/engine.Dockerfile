# The engine binary alone. Service images copy the Linux one in
# (COPY --from=ghcr.io/phlohouse/phlo-transform-engine:<commit> /phlo-transform ...),
# and `phlo transform install` downloads the one for its own machine.
# The Linux binary is built on manylinux_2_28, so it runs on any glibc 2.28+ image.
FROM scratch
ARG TARGETOS
ARG TARGETARCH
COPY dist/${TARGETOS}/${TARGETARCH}/ /
