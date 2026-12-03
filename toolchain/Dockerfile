# P formal-modelling toolchain (compiler, PChecker) built from source at a pinned commit.
# Source: https://github.com/p-org/P at 05038c898acb9a0e25e6c6d878df3111e883991e
# (git describe: p-3.1.0-14-g05038c898; on master, no tag at this commit).
# Build steps follow the upstream Dockerfile at that commit: dotnet pack PCommandLine,
# install as a global dotnet tool; runtime stage adds JDK 17, maven, graphviz.
FROM mcr.microsoft.com/dotnet/sdk:8.0.428 AS build
# The ANTLR4 code generator shells out to java, so a JDK is needed for dotnet pack.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates openjdk-17-jdk-headless \
 && rm -rf /var/lib/apt/lists/*
ARG P_SHA=05038c898acb9a0e25e6c6d878df3111e883991e
RUN git init /src \
 && cd /src \
 && git fetch --depth 1 https://github.com/p-org/P ${P_SHA} \
 && git checkout --detach FETCH_HEAD \
 && test "$(git rev-parse HEAD)" = "${P_SHA}"
WORKDIR /src
RUN dotnet pack Src/PCompiler/PCommandLine/PCommandLine.csproj -c Release \
 && mkdir -p /nupkg \
 && cp Bld/Drops/Release/Binaries/[Pp].*.nupkg /nupkg/

FROM mcr.microsoft.com/dotnet/sdk:8.0.428
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jdk-headless maven graphviz \
 && rm -rf /var/lib/apt/lists/*
# JDK path is arch-specific; use a stable symlink for JAVA_HOME.
RUN JAVA_BIN="$(readlink -f "$(command -v java)")" \
 && JAVA_DIR="$(dirname "$(dirname "$JAVA_BIN")")" \
 && ln -s "$JAVA_DIR" /usr/lib/jvm/default-jdk
ENV JAVA_HOME=/usr/lib/jvm/default-jdk
COPY --from=build /nupkg /tmp/nupkg
RUN dotnet tool install --global --add-source /tmp/nupkg P \
 && rm -rf /tmp/nupkg
ENV PATH="${PATH}:/root/.dotnet/tools"
RUN p --help > /dev/null
WORKDIR /workspace
CMD ["bash"]
