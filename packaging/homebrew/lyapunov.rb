# Homebrew formula for LYAPUNOV.
#
# To publish: copy this file into a `homebrew-tap` repository owned by the
# release account (for example `bagichethan-decode/homebrew-tap`) at
# `Formula/lyapunov.rb`. For each new GitHub release, update `url` and
# `sha256` (the SHA-256 of the published `lyapunov-<version>-bin.tar.gz`
# release asset), commit, and users get it with:
#
#   brew tap bagichethan-decode/tap
#   brew install lyapunov
#
class Lyapunov < Formula
  desc "Distributed event reliability and fault verification platform"
  homepage "https://github.com/bagichethan-decode/LYAPUNOV"
  url "https://github.com/bagichethan-decode/LYAPUNOV/releases/download/v0.5.0/lyapunov-0.5.0-bin.tar.gz"
  sha256 "ea1ae6c0a567c73fb861261c2aee69d968e682e3549ff78d40e3b79a52936c0e"
  license "MIT"

  depends_on "openjdk@21"

  def install
    libexec.install Dir["*"]
    (bin/"lyapunov").write <<~EOS
      #!/bin/bash
      for jar in "#{libexec}"/lib/lyapunov-*-all.jar; do
        if [ -f "$jar" ]; then
          exec java -jar "$jar" "$@"
        fi
      done
      echo "lyapunov: shaded jar not found under #{libexec}/lib" >&2
      exit 1
    EOS
  end

  test do
    assert_match "LYAPUNOV", shell_output("#{bin}/lyapunov --version")
  end
end
