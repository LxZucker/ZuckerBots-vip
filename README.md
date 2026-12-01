# ZuckerBots 10.11.44 — Agendamento da divulgação

Esta atualização corrige a execução dos horários por sessão configurados no painel.

- Respeita `scheduleMode`, `startTime`, `stopTime` e `timezone` de cada sessão.
- Usa `America/Sao_Paulo` quando o fuso não estiver definido.
- Suporta horários que atravessam a meia-noite (ex.: 22:00 até 06:00).
- Não inicia envios fora da janela e pausa a fila ao atingir o horário de parada.
- Revalida o horário antes de cada grupo e de cada espaço enviado.
- Sessões em modo “Sem parar” mantêm o comportamento anterior.

Arquivos incluídos: `package.json`, `zucker-update.json` e `dados/src/index.js`.
Não inclui sessões, credenciais, bancos locais, mídias ou `node_modules`.
