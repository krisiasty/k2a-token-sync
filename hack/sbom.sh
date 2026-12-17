#!/usr/bin/env bash
# Writes the CycloneDX SBOM for one release artifact. GoReleaser runs it for
# each archive, and hack/image-sboms.sh for each image platform, so every SBOM
# is made with the same settings, which are all here.
#
#   sbom.sh <syft source> <output file> [extra syft flags...]
#
# Settings:
#   - CycloneDX 1.6. Syft's default moves with Syft: 1.57.2 writes 1.7, and
#     1.6 is the newest version Dependency-Track is known to import.
#     hack/check-sboms.sh fails the release on any other version.
#   - Go module licenses come from the local module cache, which the build has
#     just filled, rather than from network lookups.
#   - Packages only. Without this, an image SBOM also lists every file in the
#     image, nearly a thousand entries that each consumer then imports.
#   - No CPEs on third-party Go modules. Syft guesses them from the module
#     path, and the guesses can name a different product in NVD:
#     google.golang.org/protobuf becomes google:protobuf, which is the C++
#     library, so NVD's protobuf CVEs get matched against the Go module. Go
#     modules are matched by purl instead, against the Go vulnerability
#     database and GitHub Advisories, which is how govulncheck, Grype and
#     Trivy match them too. The standard library keeps its CPE, golang:go,
#     which is accurate.
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: $0 <syft source> <output file> [extra syft flags...]" >&2
  exit 2
fi
source=$1
sbom=$2
shift 2

export SYFT_GOLANG_SEARCH_LOCAL_MOD_CACHE_LICENSES=true
export SYFT_FILE_METADATA_SELECTION=none

raw="${sbom}.syft"
trap 'rm -f "${raw}"' EXIT
syft scan --quiet "${source}" "$@" --output "cyclonedx-json@1.6=${raw}"

# syft:cpe23 properties hold Syft's alternative CPE guesses.
jq -c '
  (.components[]?
    | select((.purl // "") | startswith("pkg:golang/"))
    | select((.purl | startswith("pkg:golang/stdlib@")) | not))
  |= (del(.cpe)
      | if .properties then .properties |= map(select(.name != "syft:cpe23")) else . end
      | if .properties == [] then del(.properties) else . end)
' "${raw}" > "${sbom}"
