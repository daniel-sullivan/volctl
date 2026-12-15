FROM docker.io/library/golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
ARG VERSION=dev
RUN CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /volctl-csi .

FROM docker.io/library/alpine:3.23
# mount/umount, blkid, mkfs.ext4/fsck/resize2fs for k8s mount-utils SafeFormatAndMount
RUN apk add --no-cache util-linux e2fsprogs e2fsprogs-extra
COPY --from=build /volctl-csi /usr/local/bin/volctl-csi
ENTRYPOINT ["/usr/local/bin/volctl-csi"]
