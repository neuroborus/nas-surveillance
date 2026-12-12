#!/bin/sh
set -eu
export LC_ALL=C DEBIAN_FRONTEND=noninteractive

snapshot_sources() {
    rm -f /etc/apt/sources.list /etc/apt/sources.list.d/*
    rm -rf /var/lib/apt/lists/*
    cp "/locks/$1.sources" /etc/apt/sources.list.d/snapshot.sources
}

update() {
    apt-get -o APT::Update::Error-Mode=any update
    sha256sum --strict --check "/locks/$1-release-metadata.txt"
}

deb_record() {
    hash=$(sha256sum "$1")
    printf '%s\t' "${hash%% *}"
    dpkg-deb --showformat='${Package}\t${Architecture}\t${Version}\n' --show "$1"
}

verify_downloads() {
    expected=$1
    shift
    for package do
        deb_record "$package"
    done > /tmp/downloaded
    sort /tmp/downloaded > /tmp/downloaded.sorted
    sort "$expected" > /tmp/expected
    cmp /tmp/expected /tmp/downloaded.sorted
}

download() {
    lock=$1
    mkdir -m 1777 /debs
    cd /debs
    set --
    while IFS="$(printf '\t')" read -r hash name architecture version; do
        # APT selects Architecture: all packages by their unqualified names.
        if [ "$architecture" != all ]; then
            name=$name:$architecture
        fi
        set -- "$@" "$name=$version"
    done < "$lock"
    apt-get download "$@"
    verify_downloads "$lock" ./*.deb
}

inventory() {
    dpkg-query -W -f='${db:Status-Status}\t${Package}\t${Architecture}\t${Version}\n' \
        > /tmp/dpkg-status
    awk -F '\t' '$1 == "installed" {print $2 "\t" $3 "\t" $4}' /tmp/dpkg-status
}

install() {
    lock=/locks/$1-packages.tsv
    verify_downloads "$lock" /debs/*.deb

    # The pinned base supplies the unchanged packages. Only locked rows can
    # add packages or replace the version for an existing name/architecture.
    inventory > /tmp/base-packages
    cut -f 2-4 "$lock" >> /tmp/base-packages
    awk -F '\t' '{packages[$1 FS $2] = $0} END {for (key in packages) print packages[key]}' \
        /tmp/base-packages > /tmp/expected
    sort /tmp/expected > /tmp/expected.sorted

    rm -f /etc/apt/sources.list /etc/apt/sources.list.d/*
    rm -rf /var/lib/apt/lists/*
    apt-get install -y --no-install-recommends /debs/*.deb
    inventory > /tmp/installed
    sort /tmp/installed > /tmp/installed.sorted
    cmp /tmp/expected.sorted /tmp/installed.sorted

    if [ "$1" = builder ]; then
        test "$(rustc --version)" = 'rustc 1.100.1 (20ddd0171 2026-11-25)'
        test "$(pkg-config --modversion sqlite3)" = '3.40.1'
    else
        for tool in ffmpeg ffprobe; do
            version=$("$tool" -version)
            case "$version" in
                "$tool version 8.0.1-3ubuntu2 "*) ;;
                *) printf 'Unexpected %s version\n' "$tool" >&2; exit 1 ;;
            esac
        done
        test -f /usr/lib/x86_64-linux-gnu/dri/iHD_drv_video.so
    fi

    apt-get clean
    rm -rf /var/lib/apt/lists/* /var/cache/apt/*.bin
    rm -f /tmp/base-packages /tmp/dpkg-status /tmp/downloaded /tmp/downloaded.sorted \
        /tmp/expected /tmp/expected.sorted /tmp/installed /tmp/installed.sorted
}

case "$1" in
    bootstrap)
        snapshot_sources ubuntu
        # The minimal base has no CA bundle. APT still checks archive
        # signatures and the exact InRelease bytes on this bootstrap source.
        sed -i 's|^URIs: https:|URIs: http:|' /etc/apt/sources.list.d/snapshot.sources
        update ubuntu
        awk -F '\t' '$2 == "ca-certificates"' /locks/ubuntu-packages.tsv > /tmp/ca-packages.tsv
        download /tmp/ca-packages.tsv
        dpkg-deb --extract ./*.deb /tmp/ca
        mkdir /bootstrap
        cat /tmp/ca/usr/share/ca-certificates/mozilla/*.crt > /bootstrap/ca-certificates.crt
        ;;
    download)
        snapshot_sources "$2"
        if [ "$2" = ubuntu ]; then
            printf 'Acquire::https::CaInfo "/bootstrap/ca-certificates.crt";\n' \
                > /etc/apt/apt.conf.d/99snapshot-ca
        fi
        update "$2"
        download "/locks/$2-packages.tsv"
        ;;
    install)
        install "$2"
        ;;
    *)
        exit 2
        ;;
esac
