# syntax=docker/dockerfile:1

FROM node:26-alpine AS builder

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci

COPY . .
RUN npm run build

FROM nginx:1.28-alpine AS runtime

COPY nginx.conf /etc/nginx/nginx.conf
COPY --from=builder /app/dist /usr/share/nginx/html

# Ensure static assets are readable when running as the unprivileged nginx user.
RUN chown -R nginx:nginx /usr/share/nginx/html

USER nginx
EXPOSE 5175
CMD ["nginx", "-e", "stderr", "-g", "daemon off;"]
