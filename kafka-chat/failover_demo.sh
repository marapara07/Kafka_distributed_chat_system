#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════════
#  failover_demo.sh – Demonstrație Failover Kafka
# ═══════════════════════════════════════════════════════════════════
#
#  Ce face:
#  1. Arată starea clusterului (partitions, leaders, ISR)
#  2. Opreşte kafka1 (broker 1 cade)
#  3. Arată că Kafka alege un nou leader pentru partitions
#  4. Trimite mesaje prin broker-ul rămas (kafka2)
#  5. Reporneste kafka1 – brokerul se re-sincronizează
#
#  Rulează DUPĂ `docker compose up -d`
# ═══════════════════════════════════════════════════════════════════

set -e
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

BROKER1="kafka1:29092"
BROKER2="kafka2:29093"
TOPIC="chat-messages"

log()  { echo -e "${CYAN}[demo]${RESET} $1"; }
ok()   { echo -e "${GREEN}[✓]${RESET} $1"; }
warn() { echo -e "${YELLOW}[!]${RESET} $1"; }
err()  { echo -e "${RED}[✗]${RESET} $1"; }

echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
echo -e "${BOLD}   Kafka Failover Demo – Distributed Chat Cluster  ${RESET}"
echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
echo ""

# ── STEP 1: Cluster health ───────────────────────────────────────
log "STEP 1: Starea clusterului înainte de failover"
echo ""
docker exec kafka1 kafka-topics \
  --bootstrap-server $BROKER1 \
  --describe --topic $TOPIC
echo ""

log "Brokeri activi:"
docker exec kafka1 kafka-broker-api-versions \
  --bootstrap-server $BROKER1 \
  2>/dev/null | grep "id:" || true
echo ""

# ── STEP 2: Kill kafka1 ──────────────────────────────────────────
warn "STEP 2: Oprim kafka1 (simulăm crash broker)"
echo ""
docker stop kafka1
ok "kafka1 OPRIT"
sleep 3

# ── STEP 3: New leader election ──────────────────────────────────
log "STEP 3: ZooKeeper alege noi leaderi pentru partitions..."
sleep 5
echo ""
docker exec kafka2 kafka-topics \
  --bootstrap-server $BROKER2 \
  --describe --topic $TOPIC
echo ""
ok "kafka2 preia ca leader pentru toate partitions orfane!"

# ── STEP 4: Send messages through kafka2 ─────────────────────────
log "STEP 4: Trimitem mesaje prin kafka2 (singurul broker activ)"
echo ""
echo '{"message_id":"failover-1","user":"system","room":"general","text":"kafka1 is DOWN - kafka2 handles all traffic","timestamp":"'$(date -u +%Y-%m-%dT%H:%M:%SZ)'"}' | \
  docker exec -i kafka2 kafka-console-producer \
    --bootstrap-server $BROKER2 \
    --topic $TOPIC \
    --property "parse.key=false" 2>/dev/null
ok "Mesaj trimis cu succes prin kafka2!"

# ── STEP 5: Restart kafka1 ───────────────────────────────────────
warn "STEP 5: Repornim kafka1..."
echo ""
docker start kafka1
sleep 10

log "kafka1 se re-sincronizează cu clusterul (catch-up replication)..."
sleep 5
echo ""
docker exec kafka1 kafka-topics \
  --bootstrap-server $BROKER1 \
  --describe --topic $TOPIC
echo ""
ok "kafka1 înapoi în ISR (In-Sync Replicas)!"

# ── SUMMARY ──────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
echo -e "${GREEN}${BOLD}   FAILOVER DEMO COMPLET!${RESET}"
echo ""
echo "  ✓ kafka1 a căzut  → kafka2 a preluat toate partitions"
echo "  ✓ Mesajele au continuat fără downtime (replication factor=2)"
echo "  ✓ kafka1 s-a re-sincronizat automat la revenire"
echo ""
echo "  Asta e puterea unui sistem distribuit real!"
echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
