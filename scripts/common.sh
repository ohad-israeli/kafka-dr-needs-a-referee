# Source inside the tools container. site <a|b> -> bootstrap + admin config.
bs() { echo "site-$1:9092"; }
ADMIN=/conf/admin.properties
