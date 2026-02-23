# Servidor de Streaming de Áudio

## Descrição
Sistema de streaming de áudio via TCP com múltiplos clientes simultâneos,
autenticação de usuários e sincronização de início entre clientes.

## Tecnologias Utilizadas
- Python 3
- TCP Sockets
- Threading
- JSON
- Wave (WAV PCM)
- SoundDevice + PortAudio

## Requisitos
- Python 3.10+
- Arquivo WAV PCM
- Linux recomendado

Instalação do ambiente:

python3 -m venv .venv
source .venv/bin/activate
pip install sounddevice numpy

Instalar PortAudio:

sudo apt install libportaudio2 portaudio19-dev

## Como Executar

### Executar Servidor
python3 server.py --wav musica.wav --port 5000 --start-delay 15

### Executar Cliente
python3 client.py --host 127.0.0.1 --port 5000 --user paula --passw 1234 --out saida.wav

## Como Testar
1. Rodar o servidor.
2. Abrir dois terminais.
3. Executar cliente em ambos.
4. Verificar sincronização.
5. Testar autenticação inválida.
6. Testar pause/resume/stop.

## Funcionalidades Implementadas
- Streaming contínuo
- Múltiplos clientes simultâneos
- Autenticação
- Sincronização
- Controle de reprodução
- Salvamento local do áudio

## Possíveis Melhorias Futuras
- Implementação via UDP
- Criptografia TLS
- Interface Web
- Métricas de latência
- Buffer adaptativo
