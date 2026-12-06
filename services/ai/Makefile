# Role D demos. Run from services/ai (or `make -C services/ai <target>` from the repo root).
# Needs Kafka + MongoDB: docker compose -f ../../infra/docker-compose.yml up -d kafka mongodb
PY ?= python3

.PHONY: timings test three-debates agent-timeout invalid-output deadlock latency demos token all-requests three-debates-reflect all-requests-reflect

test:
	PYTHONPATH=. $(PY) -m pytest tests -q

three-debates:          ## ★ 4.8: three concurrent debates, each equal to the offline benchmark
	$(PY) scripts/run_demo.py three-debates --launch

agent-timeout:          ## ★ 4.7: fairness answers after the 10 s deadline -> partial result + limitation
	$(PY) scripts/run_demo.py agent-timeout --launch

invalid-output:         ## 5.4: fairness sends a score of 1.7 -> harness rejects it
	$(PY) scripts/run_demo.py invalid-output --launch

deadlock:               ## 7.3.3: R07 with fairness abstaining -> 1-1 vote, Chair applies its tie-break
	$(PY) scripts/run_demo.py deadlock --launch

latency:                ## 5.4: 10 sequential debates, p50 / p95 end-to-end
	$(PY) scripts/run_demo.py latency --launch

all-requests:           ## all 50 benchmark requests live, each compared with the committed benchmark run
	$(PY) scripts/run_demo.py all-requests --launch

three-debates-reflect:  ## same as three-debates with AGENT_REFLECT=on (compared with the *_reflect runs)
	$(PY) scripts/run_demo.py three-debates --launch --reflect

all-requests-reflect:   ## all 50 requests with AGENT_REFLECT=on vs traces_full_debate_reflect.jsonl
	$(PY) scripts/run_demo.py all-requests --launch --reflect

timings:                ## section 9: first agent update, challenge, verdict, WebSocket delivery (50 requests)
	$(PY) scripts/run_demo.py timings --launch -n 50

demos: three-debates agent-timeout invalid-output deadlock latency

token:                  ## print a guest JWT for the panel (JWT_SECRET must match the API)
	@$(PY) scripts/dev_token.py guest-demo guest
