sudo yum reinstall -y mod_ssl
sudo ls -l /etc/httpd/conf.d/ssl.conf
sudo grep -nE 'Listen|VirtualHost|SSLEngine|SSLCertificate'   /etc/httpd/conf.d/ssl.conf
sudo httpd -M 2>&1 | grep -i ssl

sudo sed -i '/<VirtualHost _default_:443>/a\
  <Proxy *>\
    Order Allow,Deny\
    Allow from all\
  </Proxy>\
  ProxyPass / http://localhost:8080/ retry=0\
  ProxyPassReverse / http://localhost:8080/\
  ProxyPreserveHost on' /etc/httpd/conf.d/ssl.conf

sudo apachectl configtest
sudo service httpd restart
curl -k https://127.0.0.1/api/ping
