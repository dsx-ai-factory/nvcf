# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Public stand-in for the container-cache proxy image, for the hermetic harness.
# The production image is private, so fork PRs and outside contributors cannot
# pull it. The shipped config only needs stock OpenResty plus these Lua
# libraries at startup and on the Hugging Face paths.
#
# Set PROXY_IMAGE to run the harness against the production image instead.
FROM openresty/openresty:alpine-fat

# nginx.conf runs workers as `nvs` and logs to /var/log/nginx, as in production.
RUN opm get ledgetech/lua-resty-http fffonion/lua-resty-openssl knyar/nginx-lua-prometheus \
 && adduser -D -H nvs \
 && mkdir -p /etc/nginx /container_cache /proxy_cache /etc/certs /var/log/nginx \
 && chown nvs /container_cache /proxy_cache /var/log/nginx \
 && cp /usr/local/openresty/nginx/conf/mime.types /etc/nginx/mime.types

ENTRYPOINT ["openresty", "-c", "/etc/nginx/nginx.conf", "-g", "daemon off;"]
