VENV        := .venv/bin
ARGUS       := $(VENV)/argus
ARGUS_WEB   := $(VENV)/argus-web
LOG         := argus.log
WEB_LOG     := argus-web.log

# Argus runs as a launchd agent with KeepAlive, so launchd restarts it whenever
# it exits. start/stop/restart drive launchd instead of launching or killing
# the process directly; otherwise a pkill is undone by launchd and a nohup start
# runs a second copy next to launchd's (duplicate orders).
SERVICE     := com.argus.trading
PLIST       := $(HOME)/Library/LaunchAgents/$(SERVICE).plist
DOMAIN      := gui/$(shell id -u)
TARGET      := $(DOMAIN)/$(SERVICE)
PATTERN     := $(VENV)/argus$$

.PHONY: start stop restart status logs

start:
	@if pgrep -f "$(PATTERN)" > /dev/null; then \
		echo "argus is already running — use 'make restart'."; \
	elif [ -f "$(PLIST)" ]; then \
		echo "Starting argus (launchd: $(SERVICE))..."; \
		launchctl bootstrap $(DOMAIN) "$(PLIST)" 2>/dev/null || launchctl kickstart $(TARGET); \
	else \
		echo "Starting argus (no launchd agent found, running with nohup)..."; \
		nohup $(ARGUS) >> $(LOG) 2>&1 & \
	fi
	@sleep 5
	@$(MAKE) --no-print-directory status

stop:
	@echo "Stopping argus and argus-web..."
	@launchctl bootout $(TARGET) 2>/dev/null || true
	@# Clean up any copy not owned by launchd: SIGTERM first, SIGKILL if it lingers.
	@pkill -TERM -f "$(PATTERN)" 2>/dev/null || true
	@for i in 1 2 3 4 5 6 7 8 9 10; do pgrep -f "$(PATTERN)" > /dev/null || break; sleep 1; done
	@pkill -9 -f "$(PATTERN)" 2>/dev/null || true
	@lsof -ti :8000 | xargs kill -9 2>/dev/null || true
	@echo "Stopped."

restart: stop
	@$(MAKE) --no-print-directory start

status:
	@echo ""
	@n=$$(pgrep -f "$(PATTERN)" | wc -l | tr -d ' '); \
	if [ "$$n" -gt 1 ]; then \
		echo "  argus      ⚠  $$n copies running (pids $$(pgrep -f '$(PATTERN)' | tr '\n' ' ')) — run 'make restart'"; \
	elif [ "$$n" -eq 1 ]; then \
		echo "  argus      ✓  running  (pid $$(pgrep -f '$(PATTERN)'))"; \
	else \
		echo "  argus      ✗  stopped"; \
	fi
	@lsof -ti :8000 > /dev/null \
		&& echo "  argus-web  ✓  running  (port 8000)" \
		|| echo "  argus-web  ✗  stopped"
	@launchctl print $(TARGET) > /dev/null 2>&1 \
		&& echo "  launchd    ✓  $(SERVICE) loaded (auto-restarts argus)" \
		|| echo "  launchd    ✗  $(SERVICE) not loaded"
	@echo ""

logs:
	@tail -f $(LOG)
