# 前置:宿主机 `npm run build` 产出 dist/,镜像只装 nginx(离线友好,不依赖 Docker Hub 的 node 镜像)
FROM nginx:latest
COPY dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
