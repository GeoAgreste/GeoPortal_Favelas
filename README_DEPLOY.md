# ComMap-TEC — versão online (Render + Neon)

## Estrutura
- `app.py`: backend Flask e API REST.
- `index.html`: frontend adaptado para consultar e gravar no backend.
- `static/1_logo_color_ComMap.png`: logo oficial.
- `static/fundo.png`: imagem do GeoPortal exibida no espaço de prévia/print.
- `requirements.txt`: dependências.
- `render.yaml`: configuração de implantação.

## Configuração no Render
Crie um Web Service apontando para a raiz deste repositório.

- Build Command: `pip install -r requirements.txt`
- Start Command: `gunicorn app:app --workers 1 --threads 4 --timeout 120`

Configure:
- `DATABASE_URL`: URL de conexão do Neon (use a URL pooled com SSL).
- `SECRET_KEY`: chave aleatória longa e privada.
- `ADMIN_USERNAME`: usuário administrativo desejado.
- `ADMIN_PASSWORD`: senha administrativa forte.
- `COOKIE_SECURE`: `true`
- `KEEP_ALIVE_DB_ENABLED`: `true`
- `KEEP_ALIVE_DB_INTERVAL`: `250` (segundos)
- `KEEP_ALIVE_ENABLED`: `true`
- `KEEP_ALIVE_INTERVAL`: `450` (segundos)
- `KEEP_ALIVE_TIMEOUT`: `15`
- `KEEP_ALIVE_URL`: `https://SEU-SERVICO.onrender.com/healthz`

Não use `admin/admin`; as credenciais são definidas exclusivamente pelas variáveis do Render.

## Banco Neon
O backend cria automaticamente a tabela `commap_bases` na primeira inicialização. Na primeira abertura do site, o frontend envia o catálogo original para o banco somente se a tabela estiver vazia. A partir daí, os registros são lidos e gravados no Neon.

## Rotas para teste
- `/healthz`: saúde do serviço Render.
- `/api/health`: testa conexão com Neon.
- `/api/bases`: lista as bases do catálogo.
- `/static/1_logo_color_ComMap.png`: logo.
- `/static/fundo.png`: imagem de prévia.

## Observações
- Use um único worker Gunicorn para evitar múltiplas rotinas Keep Alive no mesmo serviço.
- O Keep Alive reduz a chance de suspensão por inatividade, mas não substitui limites e políticas dos planos Render/Neon.
- O cadastro de base submetido pelo usuário é público, conforme o comportamento original do frontend. A criação, edição e exclusão administrativa exigem login.
