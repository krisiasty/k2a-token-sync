#!/usr/bin/env bash
# Writes a CycloneDX SBOM for each platform of the images GoReleaser built, into
# dist/ next to the archive SBOMs. Run it after `goreleaser release`: it finds
# the images in dist/artifacts.json.
#
#   registry  scans the index the release pushed, by digest rather than by tag,
#             one SBOM per platform (release job)
#   docker    scans the per-platform images a snapshot loads into the local
#             daemon, because a snapshot pushes nothing (dry-run job)
#
# Both modes write the same file names, so the dry run checks the same output
# that a release uploads.
set -euo pipefail

mode=${1:-}
case "${mode}" in
  registry | docker) ;;
  *)
    echo "usage: $0 registry|docker" >&2
    exit 2
    ;;
esac

dist=${DIST:-dist}
project=$(jq -r '.project_name' "${dist}/metadata.json")
version=$(jq -r '.version' "${dist}/metadata.json")

# The tag and latest name the same image, so keep one entry per digest. A
# release has one entry, the index. A snapshot has one per platform.
images=$(jq -c '[.[] | select(.type == "Docker Image")] | unique_by(.extra.Digest) | .[]' "${dist}/artifacts.json")
if [ -z "${images}" ]; then
  echo "::error::${dist}/artifacts.json lists no images"
  exit 1
fi

# The same license lookup as the archive SBOMs in .goreleaser.yaml.
export SYFT_GOLANG_SEARCH_LOCAL_MOD_CACHE_LICENSES=true

written=0
while read -r image; do
  name=$(jq -r '.name' <<<"${image}")
  digest=$(jq -r '.extra.Digest // empty' <<<"${image}")
  if [ -z "${digest}" ]; then
    echo "::error::no digest recorded for ${name}"
    exit 1
  fi
  while read -r platform; do
    case "${mode}" in
      # ${name%:*} drops the tag, leaving the repository.
      registry) source="registry:${name%:*}@${digest}" ;;
      docker) source="docker:${name}" ;;
    esac
    sbom="${dist}/${project}_${version}_image_${platform//\//_}.cdx.json"
    echo "scanning ${source} (${platform}) into ${sbom}"
    syft scan --quiet "${source}" --platform "${platform}" --output "cyclonedx-json@1.6=${sbom}"
    written=$((written + 1))
  done < <(jq -r '.extra.Platforms[]' <<<"${image}")
done <<<"${images}"

echo "wrote ${written} image SBOM(s)"
