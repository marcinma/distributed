# OpenResty with lua-resty-http (HTTP client for the /metrics poll).
# "alpine-fat" includes opm, the OpenResty package manager.
# resty.dns.resolver and cjson are already part of OpenResty.
FROM openresty/openresty:alpine-fat

RUN opm get ledgetech/lua-resty-http

# nginx.conf is mounted by docker-compose.yml, so you can edit it without a rebuild
# (docker compose restart openresty).
