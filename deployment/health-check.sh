#!/bin/bash
# FenicDB Health Check Script
# Returns 0 if healthy, 1 if unhealthy

set -e

FENICDB_HOST="${FENICDB_HOST:-127.0.0.1}"
FENICDB_PORT="${FENICDB_PORT:-6379}"
DASHBOARD_PORT="${FENICDB_DASHBOARD_PORT:-8081}"
PASSWORD="${FENICDB_PASSWORD}"
TIMEOUT="${FENICDB_HEALTH_TIMEOUT:-5}"

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m' # No Color

# Test database connectivity
echo "Checking database connectivity..."
if [ -n "$PASSWORD" ]; then
    PING_RESULT=$(timeout $TIMEOUT redis-cli -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" --no-auth-warning PING 2>/dev/null || echo "FAIL")
else
    PING_RESULT=$(timeout $TIMEOUT redis-cli -h $FENICDB_HOST -p $FENICDB_PORT PING 2>/dev/null || echo "FAIL")
fi

if [ "$PING_RESULT" != "PONG" ]; then
    echo -e "${RED}✗ Database UNHEALTHY${NC} - PING failed"
    exit 1
fi

echo -e "${GREEN}✓ Database healthy${NC}"

# Test dashboard (if enabled)
if [ -n "$DASHBOARD_PORT" ]; then
    echo "Checking dashboard..."
    HTTP_CODE=$(timeout $TIMEOUT curl -s -o /dev/null -w "%{http_code}" http://$FENICDB_HOST:$DASHBOARD_PORT/ || echo "000")
    
    if [ "$HTTP_CODE" = "200" ] || [ "$HTTP_CODE" = "401" ]; then
        echo -e "${GREEN}✓ Dashboard healthy${NC}"
    else
        echo -e "${RED}✗ Dashboard UNHEALTHY${NC} - HTTP $HTTP_CODE"
        exit 1
    fi
fi

# Test write/read operation
echo "Testing write/read..."
if [ -n "$PASSWORD" ]; then
    redis-cli -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" --no-auth-warning SET __health_check__ "$(date +%s)" > /dev/null
    READ_RESULT=$(redis-cli -h $FENICDB_HOST -p $FENICDB_PORT -a "$PASSWORD" --no-auth-warning GET __health_check__)
else
    redis-cli -h $FENICDB_HOST -p $FENICDB_PORT SET __health_check__ "$(date +%s)" > /dev/null
    READ_RESULT=$(redis-cli -h $FENICDB_HOST -p $FENICDB_PORT GET __health_check__)
fi

if [ -n "$READ_RESULT" ]; then
    echo -e "${GREEN}✓ Write/Read operations healthy${NC}"
else
    echo -e "${RED}✗ Write/Read FAILED${NC}"
    exit 1
fi

echo -e "${GREEN}=== All health checks passed ===${NC}"
exit 0
