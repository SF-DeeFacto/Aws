# OpenSearch REST API 프록시 (9200)
server {
    listen 9200;
    location / {
        proxy_pass [opensearch url]; # url 입력시 [ ] 제거
        proxy_ssl_verify off;
    }
}

# OpenSearch Dashboards 프록시 (5601)
server {
    listen 5601;
    location / {
        proxy_pass [opensearch dashboard url]; # url 입력시 [ ] 제거
        proxy_ssl_verify off;
    }
}
