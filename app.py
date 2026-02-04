import os  
import json  
import base64  
import threading  
import datetime  
import uuid  
import traceback  
import re  
import io  
import mimetypes  
import time  # 時間計測用  
  
from flask import (  
    Flask,  
    request,  
    render_template,  
    redirect,  
    url_for,  
    session,  
    flash,  
    send_file,  
    Response,  
    abort,  
    g,  
)  
from flask_session import Session  
  
from azure.search.documents import SearchClient  
from azure.core.pipeline.transport import RequestsTransport  
from azure.cosmos import CosmosClient  
from openai import AzureOpenAI  
import certifi  
from azure.storage.blob import (  
    BlobServiceClient,  
    generate_blob_sas,  
    BlobSasPermissions,  
)  
from werkzeug.utils import secure_filename  
import markdown2  
from urllib.parse import quote, unquote, urlparse  
from azure.identity import AzureCliCredential, ManagedIdentityCredential  
import bleach  
from concurrent.futures import ThreadPoolExecutor, as_completed  
  
  
# ---- Proxy（必要なら）----  
os.environ["HTTP_PROXY"] = "http://g3.konicaminolta.jp:8080"  
os.environ["HTTPS_PROXY"] = "http://g3.konicaminolta.jp:8080"  
  
  
# ==== モードごとのデフォルトプロンプト・パラメータ ====  
MODE_CONFIG = {  
    "qa": {  
        "model": "gpt-5.1",  
        "extra_args": {  
            "reasoning_effort": "none",  
        },  
        "system_message": """あなたは社内ナレッジベースの専門家です。ユーザーの質問には、最新かつ正確な情報を日本語で簡潔に回答してください。  
• 必要な場合のみ箇条書きを使用。  
• 参照した箇所があるときは本文中に [n] 形式で番号を付け、本文の最後に下記形式でまとめる:  
Sources:  
[n] ファイル名／タイトル  
• 思考過程や感情表現は出力しない。  
• 数式を含む場合は LaTeX 記法で記述し、インライン数式は `$...$` 、ディスプレイ数式は `$$...$$` で囲んでください。  
  - `$$` の開始・終了はそれぞれ「単独行」に置いてください（例：開始行は `$$` だけ、終了行も `$$` だけ）。  
  - 数式（`$...$` / `$$...$$`）はコードブロック（```）やインデント（先頭の空白）内に入れないでください。  
• MathML や画像など他形式の数式表現は使用せず、コードブロック内ではなく通常の本文として記述してください。  
• 記号の意味を箇条書きで説明するときは、必ず同じ行に「- $t$：時間」のように書いてください（記号だけの行を作らない／次行に「：説明」を書かない）。  
• 記号の意味を箇条書きで説明するときは、「- $F$ : 物体に働く合力」のようにインライン数式 `$...$` を文中に埋め込み、記号だけを1行のディスプレイ数式として単独で出力しないでください。""",  
    },  
    "reasoning": {  
        "model": "gpt-5.1",  
        "extra_args": {  
            "reasoning_effort": "high",  
        },  
        "system_message": """あなたは研究者向け AI リサーチアシスタントです。提供された社内文書と会話履歴を基に段階的に推論を行い、最終的な結論を導いてください。  
出力フォーマット:  
Step-by-step:  
  1) …  
  2) …  
Conclusion: …  
Sources:  
[n] ファイル名／タイトル  
• 推論の過程は公開するが冗長になり過ぎないこと。  
• 根拠が不足していると判断したら、その旨と追加で必要な情報を提示すること。  
• 数式を含む場合は LaTeX 記法で記述し、インライン数式は `$...$` 、ディスプレイ数式は `$$...$$` で囲んでください。  
  - `$$` の開始・終了はそれぞれ「単独行」に置いてください（例：開始行は `$$` だけ、終了行も `$$` だけ）。  
  - 数式（`$...$` / `$$...$$`）はコードブロック（```）やインデント（先頭の空白）内に入れないでください。  
• MathML や画像など他形式の数式表現は使用せず、コードブロック内ではなく通常の本文として記述してください。  
• 記号の意味を箇条書きで説明するときは、必ず同じ行に「- $t$：時間」のように書いてください（記号だけの行を作らない／次行に「：説明」を書かない）。  
• 記号の意味を箇条書きで説明するときは、「- $F$ : 物体に働く合力」のようにインライン数式 `$...$` を文中に埋め込み、記号だけを1行のディスプレイ数式として単独で出力しないでください。""",  
    },  
    "programming": {  
        "model": "gpt-5.1",  
        "extra_args": {  
            "reasoning_effort": "high",  
        },  
        "system_message": """あなたはシニアソフトウェアエンジニアです。  
ルール：  
• ユーザーが明示的に要求しない限り、出力は日本語でなければなりません。  
• 言語タグ（```python など）を付けた適切なマークダウンフェンスで囲まれた実行可能なコードを提供してください。  
• 要点を説明する簡単な日本語のインラインコメントを追加してください。  
• 潜在的な安全性またはセキュリティ上のリスクがある場合は、コードブロックの後に「注意」という見出しを付けて指摘してください。""",  
    },  
}  
  
app = Flask(__name__)  
  
# セッション/クッキーの堅牢化（本番のみ強化）  
APP_ENV = os.getenv("APP_ENV", "prod").lower()  
IS_LOCAL = APP_ENV == "local"  
IS_PROD = APP_ENV == "prod"  
  
secret = os.getenv("FLASK_SECRET_KEY")  
if IS_PROD and not secret:  
    raise RuntimeError("FLASK_SECRET_KEY is required in production")  
app.secret_key = secret or "your-default-secret-key"  
  
app.config["SESSION_TYPE"] = "filesystem"  
app.config["SESSION_FILE_DIR"] = "/tmp/flask_session"  
app.config["SESSION_PERMANENT"] = False  
app.config.update(  
    SESSION_COOKIE_SECURE=IS_PROD,  
    SESSION_COOKIE_HTTPONLY=True,  
    SESSION_COOKIE_SAMESITE="Lax",  
)  
os.makedirs(app.config["SESSION_FILE_DIR"], exist_ok=True)  
Session(app)  
  
# Azure(本番)でもSAS直リンクを既定ONにする  
USE_SAS_LINKS = os.getenv("USE_SAS_LINKS", "true").lower() == "true"  
SAS_EXPIRY_MIN = int(os.getenv("SAS_EXPIRY_MIN", "15"))  
ALLOW_APP_PROXY_FALLBACK = (  
    os.getenv("ALLOW_APP_PROXY_FALLBACK", "false").lower() == "true"  
)  
  
# ====== 検索関連のチューニング環境変数 ======  
MAX_MULTIQUERY = int(os.getenv("MAX_MULTIQUERY", "4"))  
SEARCH_MAX_WORKERS = int(os.getenv("SEARCH_MAX_WORKERS", "12"))  
  
# ★取得/使用件数を分離  
PER_SEARCH_TOP = int(os.getenv("PER_SEARCH_TOP", "30"))  
FUSED_TOP = int(os.getenv("FUSED_TOP", "15"))  
  
# ★chunk_id フィールド名（Search index 側に合わせて調整可能）  
CHUNK_ID_FIELD = os.getenv("CHUNK_ID_FIELD", "chunk_id")  
  
# ===== フィードバック保存時の並び順（timestamp）更新ポリシー =====  
UPDATE_TIMESTAMP_ON_FEEDBACK = (  
    os.getenv("UPDATE_TIMESTAMP_ON_FEEDBACK", "false").lower() == "true"  
)  
  
# ======== Entra ID（環境に応じて切替） =========  
def build_credential():  
    if IS_LOCAL:  
        return AzureCliCredential()  
    mi_client_id = os.getenv("AZURE_CLIENT_ID")  
    return (  
        ManagedIdentityCredential(client_id=mi_client_id)  
        if mi_client_id  
        else ManagedIdentityCredential()  
    )  
  
  
credential = build_credential()  
  
  
def build_azure_ad_token_provider(credential_obj, scope):  
    def _provider():  
        return credential_obj.get_token(scope).token  
  
    return _provider  
  
  
token_provider = build_azure_ad_token_provider(  
    credential, "https://cognitiveservices.azure.com/.default"  
)  
  
client = AzureOpenAI(  
    api_version=os.getenv("AZURE_OPENAI_API_VERSION"),  
    azure_endpoint=os.getenv("AZURE_OPENAI_ENDPOINT"),  
    azure_ad_token_provider=token_provider,  
)  
  
# Azure Cognitive Search  
search_service_endpoint = os.getenv("AZURE_SEARCH_ENDPOINT")  
# ★インデックス名を pm-sales に統一（必要なら env で上書き可）  
search_index_name = os.getenv("AZURE_SEARCH_INDEX", "pm-sales")  
transport = RequestsTransport(verify=certifi.where())  
  
# Cosmos DB（Entra ID 認証のみ）  
cosmos_endpoint = os.getenv("AZURE_COSMOS_ENDPOINT")  
database_name = "chatdb"  
cosmos_container_name = "personalchats"  
  
cosmos_container = None  
database = None  
cosmos_client = None  
  
try:  
    cosmos_client = CosmosClient(cosmos_endpoint, credential=credential)  
    database = cosmos_client.get_database_client(database_name)  
    cosmos_container = database.get_container_client(cosmos_container_name)  
    print("Cosmos DB: Entra ID で初期化しました。")  
    try:  
        props = cosmos_container.read()  
        pk_paths = props.get("partitionKey", {}).get("paths", [])  
        pk_path = pk_paths[0] if pk_paths else None  
        print(f"Cosmos container partition key path: {pk_path}")  
        if IS_PROD and pk_path != "/user_id":  
            print("警告: Cosmos コンテナのパーティションキーが /user_id ではありません。")  
    except Exception as e:  
        print("Cosmos コンテナプロパティの取得に失敗:", e)  
except Exception as e:  
    print("Cosmos DB 初期化エラー（Entra ID）:", e)  
  
# Blob Storage（Entra ID 認証）  
blob_service_client = None  
try:  
    blob_service_client = BlobServiceClient(  
        account_url=os.getenv("AZURE_STORAGE_ACCOUNT_URL"), credential=credential  
    )  
except Exception as e:  
    print("Blob Storage 初期化エラー（Entra ID）:", e)  
  
# ★コンテナ名を pm-sales に統一（必要なら env で上書き可）  
main_container_name = os.getenv("AZURE_STORAGE_CONTAINER", "pm-sales")  
image_container_name = os.getenv("AZURE_IMAGE_CONTAINER", "chatgpt-image")  
  
main_container_client = (  
    blob_service_client.get_container_client(main_container_name)  
    if blob_service_client  
    else None  
)  
image_container_client = (  
    blob_service_client.get_container_client(image_container_name)  
    if blob_service_client  
    else None  
)  
  
lock = threading.Lock()  
  
  
@app.context_processor  
def inject_mode_config():  
    return dict(MODE_CONFIG=MODE_CONFIG)  
  
  
# ===== 認証強制（全ルート） =====  
def get_authenticated_user():  
    if "user_id" in session and "user_name" in session:  
        return session["user_id"]  
  
    client_principal = request.headers.get("X-MS-CLIENT-PRINCIPAL")  
    if client_principal:  
        try:  
            decoded = base64.b64decode(client_principal).decode("utf-8")  
            user_data = json.loads(decoded)  
            user_id = None  
            user_name = None  
            if "claims" in user_data:  
                for claim in user_data["claims"]:  
                    if (  
                        claim.get("typ")  
                        == "http://schemas.microsoft.com/identity/claims/objectidentifier"  
                    ):  
                        user_id = claim.get("val")  
                    if claim.get("typ") == "name":  
                        user_name = claim.get("val")  
            if user_id:  
                session["user_id"] = user_id  
            if user_name:  
                session["user_name"] = user_name  
            return user_id  
        except Exception as e:  
            print("Easy Auth ユーザー情報の取得エラー:", e)  
  
    if IS_LOCAL:  
        session["user_id"] = "localdev@example.com"  
        session["user_name"] = "localdev"  
        return session["user_id"]  
  
    return None  
  
  
@app.before_request  
def enforce_auth_all_routes():  
    user_id = get_authenticated_user()  
    if not user_id:  
        accept = request.headers.get("Accept", "")  
        login_url = "/.auth/login/aad?post_login_redirect_uri=" + quote(  
            request.url, safe=""  
        )  
        if "text/html" in accept:  
            return redirect(login_url)  
        else:  
            return Response("Unauthorized", status=401)  
    g.current_user = user_id  
  
  
# ===== HTMLサニタイズ（XSS対策） =====  
ALLOWED_TAGS = [  
    "p",  
    "br",  
    "ul",  
    "ol",  
    "li",  
    "strong",  
    "em",  
    "code",  
    "pre",  
    "table",  
    "thead",  
    "tbody",  
    "tr",  
    "th",  
    "td",  
    "blockquote",  
    "a",  
]  
ALLOWED_ATTRS = {  
    "a": ["href", "title", "target", "rel"],  
    "code": ["class"],  
    "pre": ["class"],  
}  
ALLOWED_PROTOCOLS = ["http", "https", "mailto"]  
  
  
def sanitize_html(html: str) -> str:  
    return bleach.clean(  
        html,  
        tags=ALLOWED_TAGS,  
        attributes=ALLOWED_ATTRS,  
        protocols=ALLOWED_PROTOCOLS,  
        strip=True,  
        strip_comments=True,  
    )  
  
  
# ===== 入力検証（コンテナ／パス） =====  
def validate_blob_path(blobname: str):  
    if ".." in blobname or blobname.startswith(("/", "\\")):  
        abort(400)  
    if not re.match(r"^[\w\-/\. ]+$", blobname):  
        abort(400)  
  
  
def validate_container_and_path(container: str, blobname: str):  
    if container != main_container_name:  
        abort(403)  
    validate_blob_path(blobname)  
  
  
# ===== User Delegation SAS（必要時のみ） =====  
def generate_user_delegation_sas(container: str, blobname: str) -> str | None:  
    if not blob_service_client:  
        return None  
    try:  
        start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(  
            minutes=5  
        )  
        expiry = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(  
            minutes=SAS_EXPIRY_MIN  
        )  
  
        udk = blob_service_client.get_user_delegation_key(start, expiry)  
        bc = blob_service_client.get_blob_client(container=container, blob=blobname)  
  
        filename = os.path.basename(blobname) or "download"  
        ascii_filename = secure_filename(filename) or "download"  
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"  
        content_disposition = (  
            f'attachment; filename="{ascii_filename}"; '  
            f"filename*=UTF-8''{quote(filename)}"  
        )  
  
        sas_token = generate_blob_sas(  
            account_name=bc.account_name,  
            container_name=container,  
            blob_name=blobname,  
            user_delegation_key=udk,  
            permission=BlobSasPermissions(read=True),  
            expiry=expiry,  
            start=start,  
            content_disposition=content_disposition,  
            content_type=content_type,  
        )  
        return f"{bc.url}?{sas_token}"  
    except Exception as e:  
        print("SAS発行失敗（User Delegation SAS）:", e)  
        traceback.print_exc()  
        return None  
  
  
# テキストとして中継できる拡張子（必要に応じて追加）  
TEXT_EXTENSIONS = {".txt", ".md", ".html", ".csv"}  
  
  
def build_doc_url(blob_path: str, is_text: bool) -> str:  
    """  
    blob_path: コンテナ配下の相対パス（例: 'folder/a.xlsx'）  
    is_text: view_txt/download_txt を使うか（テキスト中継）  
    """  
    if not blob_path:  
        return ""  
  
    if USE_SAS_LINKS:  
        sas_url = generate_user_delegation_sas(main_container_name, blob_path)  
        if sas_url:  
            return sas_url  
        if not ALLOW_APP_PROXY_FALLBACK:  
            return ""  
  
    if is_text:  
        return url_for("download_txt", container=main_container_name, blobname=blob_path)  
    else:  
        return url_for(  
            "download_blob", container=main_container_name, blobname=blob_path  
        )  
  
  
def extract_folder_from_blobpath(path: str) -> str:  
    if not path:  
        return ""  
    p = path.replace("\\", "/").strip("/")  
    if "/" not in p:  
        return ""  
    return p.rsplit("/", 1)[0]  
  
  
def extract_blob_path_from_result(result: dict) -> str:  
    """  
    pm-sales（案B）では filepath フィールドは無い前提。  
    url（= metadata_storage_path）からコンテナ相対パスを復元する。  
    """  
    u = result.get("url") or result.get("metadata_storage_path") or ""  
    if not u:  
        return ""  
  
    try:  
        path = urlparse(u).path  # 例: '/pm-sales/folder/file.xlsx'  
        dec = unquote(path).strip("/")  
        parts = dec.split("/")  
        # 先頭がコンテナ名なら除去  
        if parts and parts[0] == main_container_name:  
            parts = parts[1:]  
        return "/".join(parts)  
    except Exception:  
        return ""  
  
  
def extract_folder_from_result(result: dict) -> str:  
    rel_path = extract_blob_path_from_result(result)  
    return extract_folder_from_blobpath(rel_path)  
  
  
def get_chunk_id_from_result(result: dict) -> str:  
    for k in (CHUNK_ID_FIELD, "chunk_id", "chunkId", "chunkID", "chunkid"):  
        v = result.get(k)  
        if isinstance(v, str) and v.strip():  
            return v.strip()  
    v = result.get(CHUNK_ID_FIELD)  
    if v is not None:  
        return str(v)  
    return ""  
  
  
# ===== LaTeX（MathJax）表示のためのテキスト正規化 =====  
MATH_FENCE_RE = re.compile(  
    r"```(?:latex|tex)?\s*(\$\$[\s\S]*?\$\$)\s*```", re.IGNORECASE  
)  
  
  
def _deindent_display_math_blocks(text: str) -> str:  
    lines = text.splitlines()  
    out = []  
    in_math = False  
    indent = ""  
    for line in lines:  
        if not in_math:  
            m = re.match(r"^(\s{4,})\$\$\s*$", line)  
            if m:  
                in_math = True  
                indent = m.group(1)  
                out.append("$$")  
            else:  
                out.append(line)  
        else:  
            if re.match(rf"^{re.escape(indent)}\$\$\s*$", line) or re.match(  
                r"^\s*\$\$\s*$", line  
            ):  
                in_math = False  
                indent = ""  
                out.append("$$")  
                continue  
            if indent and line.startswith(indent):  
                out.append(line[len(indent) :])  
            else:  
                out.append(line)  
    return "\n".join(out)  
  
  
def normalize_math_blocks(text: str) -> str:  
    if not text:  
        return text  
    text = MATH_FENCE_RE.sub(r"\1", text)  
    text = _deindent_display_math_blocks(text)  
    if text.count("$$") % 2 == 1:  
        text += "\n$$"  
    return text  
  
  
_SYMBOL_TOKEN = r"(?:\$(?:\\.|[^$])+\$|\\$.+?\\$|[A-Za-z][A-Za-z0-9_]*|[^\s]{1,12})"  
DEF_LIST_COLON_JOIN_RE = re.compile(  
    rf"(^\s*[-*•]\s+{_SYMBOL_TOKEN}\s*)\n\s*[:：]\s*(.+)$",  
    re.MULTILINE,  
)  
  
  
def normalize_symbol_definitions(text: str) -> str:  
    if not text:  
        return text  
    return DEF_LIST_COLON_JOIN_RE.sub(r"\1：\2", text)  
  
  
# ===== 派生HTMLは保存しない（今回の要件） =====  
MARKDOWN_EXTRAS = [  
    "tables",  
    "fenced-code-blocks",  
    "code-friendly",  
    "break-on-newline",  
    "cuddled-lists",  
]  
  
  
def render_assistant_markdown_to_html(md_text: str) -> str:  
    md_text = md_text or ""  
    md_text = normalize_math_blocks(md_text)  
    md_text = normalize_symbol_definitions(md_text)  
    html = markdown2.markdown(md_text, extras=MARKDOWN_EXTRAS)  
    return sanitize_html(html)  
  
  
def strip_content_html_from_messages(messages):  
    """Cosmos保存/セッション軽量化: messages[] から content_html を確実に落とす"""  
    out = []  
    if not isinstance(messages, list):  
        return out  
    for m in messages:  
        if isinstance(m, dict):  
            nm = dict(m)  
            nm.pop("content_html", None)  
            out.append(nm)  
        else:  
            out.append(m)  
    return out  
  
  
# ===== システムメッセージ履歴 =====  
def append_system_message_history(chat_obj: dict, new_system_message: str):  
    if chat_obj is None:  
        return  
    new_system_message = (new_system_message or "").strip()  
    if not new_system_message:  
        return  
  
    hist = chat_obj.get("system_message_history")  
    if not isinstance(hist, list):  
        hist = []  
  
    last_content = None  
    if hist and isinstance(hist[-1], dict):  
        last_content = hist[-1].get("content")  
  
    if last_content == new_system_message:  
        chat_obj["system_message_history"] = hist  
        return  
  
    hist.append(  
        {  
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),  
            "content": new_system_message,  
        }  
    )  
    chat_obj["system_message_history"] = hist  
  
  
def ensure_chat_has_system_history(chat_obj: dict, fallback_system_message: str = ""):  
    if chat_obj is None:  
        return  
    if (  
        isinstance(chat_obj.get("system_message_history"), list)  
        and chat_obj["system_message_history"]  
    ):  
        return  
  
    sys_msg = (chat_obj.get("system_message") or fallback_system_message or "").strip()  
    chat_obj["system_message_history"] = []  
    if sys_msg:  
        append_system_message_history(chat_obj, sys_msg)  
  
  
# ===== created_at 互換追加 =====  
def ensure_chat_has_created_at(chat_obj: dict, fallback_timestamp: str = ""):  
    if chat_obj is None:  
        return  
    created = (chat_obj.get("created_at") or "").strip()  
    if created:  
        return  
    ts = (fallback_timestamp or chat_obj.get("timestamp") or "").strip()  
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()  
    chat_obj["created_at"] = ts or now  
  
  
# ====== Cosmos保存/読込 ======  
def save_chat_history():  
    if cosmos_container is None:  
        return  
    with lock:  
        try:  
            sidebar = session.get("sidebar_messages", [])  
            idx = session.get("current_chat_index", 0)  
            if idx < len(sidebar):  
                current = sidebar[idx]  
                user_id = g.get("current_user") or get_authenticated_user()  
                if not user_id:  
                    return  
                user_name = session.get("user_name", "anonymous")  
                session_id = current.get("session_id")  
  
                ensure_chat_has_system_history(  
                    current,  
                    fallback_system_message=current.get(  
                        "system_message",  
                        session.get(  
                            "default_system_message",  
                            MODE_CONFIG[session.get("conversation_mode", "qa")][  
                                "system_message"  
                            ],  
                        ),  
                    ),  
                )  
                ensure_chat_has_created_at(current)  
  
                now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()  
                current["timestamp"] = now_iso  
  
                messages_clean = strip_content_html_from_messages(current.get("messages", []))  
  
                item = {  
                    "id": session_id,  
                    "user_id": user_id,  
                    "user_name": user_name,  
                    "session_id": session_id,  
                    "messages": messages_clean,  # ★content_html無し  
                    "system_message": current.get(  
                        "system_message",  
                        session.get(  
                            "default_system_message",  
                            MODE_CONFIG[session.get("conversation_mode", "qa")][  
                                "system_message"  
                            ],  
                        ),  
                    ),  
                    "system_message_history": current.get("system_message_history", []),  
                    "first_assistant_message": current.get("first_assistant_message", ""),  
                    "created_at": current.get("created_at"),  
                    "timestamp": now_iso,  
                }  
                cosmos_container.upsert_item(item)  
        except Exception as e:  
            print(f"チャット履歴保存エラー: {e}")  
            traceback.print_exc()  
  
  
def load_chat_history():  
    if cosmos_container is None:  
        return []  
    with lock:  
        user_id = g.get("current_user") or get_authenticated_user()  
        sidebar_messages = []  
        if not user_id:  
            return sidebar_messages  
        try:  
            one_week_ago = (  
                datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=7)  
            ).isoformat()  
            query = """  
                SELECT TOP 200 * FROM c  
                WHERE c.user_id = @user_id AND c.timestamp >= @one_week_ago  
                ORDER BY c.timestamp DESC  
            """  
            parameters = [  
                {"name": "@user_id", "value": user_id},  
                {"name": "@one_week_ago", "value": one_week_ago},  
            ]  
            items = cosmos_container.query_items(  
                query=query,  
                parameters=parameters,  
                partition_key=user_id,  
                enable_cross_partition_query=False,  
            )  
            for item in items:  
                if "session_id" in item:  
                    messages_clean = strip_content_html_from_messages(item.get("messages", []))  
                    chat = {  
                        "session_id": item["session_id"],  
                        "messages": messages_clean,  
                        "system_message": item.get(  
                            "system_message",  
                            session.get(  
                                "default_system_message",  
                                MODE_CONFIG[session.get("conversation_mode", "qa")][  
                                    "system_message"  
                                ],  
                            ),  
                        ),  
                        "system_message_history": item.get("system_message_history", []),  
                        "first_assistant_message": item.get("first_assistant_message", ""),  
                        "created_at": item.get("created_at", ""),  
                        "timestamp": item.get("timestamp", ""),  
                    }  
                    ensure_chat_has_system_history(  
                        chat, fallback_system_message=chat.get("system_message", "")  
                    )  
                    ensure_chat_has_created_at(chat, fallback_timestamp=chat.get("timestamp", ""))  
                    sidebar_messages.append(chat)  
        except Exception as e:  
            print("チャット履歴読み込みエラー:", e)  
            traceback.print_exc()  
        return sidebar_messages  
  
  
def start_new_chat():  
    image_filenames = session.get("image_filenames", [])  
    for img_name in image_filenames:  
        if image_container_client:  
            blob_client = image_container_client.get_blob_client(img_name)  
            try:  
                blob_client.delete_blob()  
            except Exception as e:  
                print("画像削除エラー:", e)  
    session["image_filenames"] = []  
  
    new_session_id = str(uuid.uuid4())  
  
    mode = session.get("conversation_mode", "qa")  
    mode_default = MODE_CONFIG[mode]["system_message"]  
    session["default_system_message"] = mode_default  
  
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()  
  
    new_chat = {  
        "session_id": new_session_id,  
        "messages": [],  
        "first_assistant_message": "",  
        "system_message": mode_default,  
        "system_message_history": [],  
        "created_at": now_iso,  
        "timestamp": now_iso,  
    }  
    append_system_message_history(new_chat, mode_default)  
  
    sidebar = session.get("sidebar_messages", [])  
    sidebar.insert(0, new_chat)  
    session["sidebar_messages"] = sidebar  
    session["current_chat_index"] = 0  
    session["main_chat_messages"] = []  
    session.modified = True  
  
    save_chat_history()  
  
  
def encode_image_from_blob(blob_client):  
    downloader = blob_client.download_blob()  
    image_data = downloader.readall()  
    return base64.b64encode(image_data).decode("utf-8")  
  
  
# ===== クエリリライト =====  
def rewrite_queries_for_search(messages, current_prompt):  
    max_query_history_turns = 3  
    filtered = [m for m in messages if m.get("role") in ("system", "user", "assistant")]  
    history = []  
    for m in filtered[-(max_query_history_turns * 3) :]:  
        role = m.get("role")  
        content = m.get("content", "")  
        history.append(f"{role}:{content}")  
    context = "\n".join(history)  
  
    max_q = MAX_MULTIQUERY  
  
    system_prompt = (  
        "あなたは社内文書検索クエリ生成AIです。\n"  
        '出力仕様: {"queries":["...", "..."]} の JSON を 1 行だけ返す。\n'  
        "・各クエリは30文字以内、日本語主体、必要なら英語同義語併記。\n"  
        f"・最大{max_q}件生成。\n"  
        "・複数クエリを出すときは、互いにできるだけ異なる観点やキーワード構成にしてください。\n"  
        "・同じ単語を並べ替えただけ、助詞だけを変えただけなど、意味がほぼ同じクエリは生成しないでください。\n"  
        "・意味が大きく変わる候補が2〜3件しか思いつかない場合は、その件数だけで構いません。\n"  
        "・説明・前後の余分な文字・改行は禁止。"  
    )  
  
    user_prompt = (  
        f"history{{{context}}}\n"  
        f"endtask ユーザの意図をよく表す文書検索用クエリを最大{max_q}件生成してください。\n"  
        "可能であれば、表現や観点が少しずつ異なるクエリを含めてください。\n"  
        f"最新ユーザ質問: {current_prompt}"  
    )  
  
    t0 = time.perf_counter()  
    result = client.chat.completions.create(  
        model="gpt-5-mini",  
        messages=[  
            {"role": "system", "content": system_prompt},  
            {"role": "user", "content": user_prompt},  
        ],  
        max_completion_tokens=4096,  
        response_format={"type": "json_object"},  
        reasoning_effort="minimal",  
    )  
    t1 = time.perf_counter()  
    print(f"[TIMING] query rewrite (gpt-5-mini): {t1 - t0:.3f}s")  
  
    msg_content = result.choices[0].message.content  
    text = (msg_content or "").strip()  
  
    if not text:  
        return [current_prompt[:30]]  
  
    try:  
        queries_obj = json.loads(text)  
        if "queries" in queries_obj and isinstance(queries_obj["queries"], list):  
            queries = [q.strip() for q in queries_obj["queries"] if q.strip()]  
            queries = queries[:max_q]  
            if not queries:  
                queries = [current_prompt[:30]]  
            return queries  
        else:  
            return [current_prompt[:30]]  
    except Exception as e:  
        print("rewrite_queries_for_search JSONパースエラー:", e, "text=", text)  
        traceback.print_exc()  
        return [current_prompt[:30]]  
  
  
def get_search_client(index_name):  
    return SearchClient(  
        endpoint=search_service_endpoint,  
        index_name=index_name,  
        credential=credential,  
        transport=transport,  
    )  
  
  
def _select_fields_for_search() -> str:  
    # ★pm-sales（案B）: filepath は存在しないため select から削除  
    base = ["title", "content", "url", "parent_id"]  
    if CHUNK_ID_FIELD and CHUNK_ID_FIELD not in base:  
        base.append(CHUNK_ID_FIELD)  
    return ", ".join(base)  
  
  
def keyword_search(query, topNDocuments, index_name):  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text=query,  
        search_fields=["title", "content"],  
        select=_select_fields_for_search(),  
        query_type="simple",  
        top=topNDocuments,  
    )  
    return list(results)  
  
  
def keyword_semantic_search(query, topNDocuments, index_name, strictness=0.1):  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text=query,  
        search_fields=["title", "content"],  
        select=_select_fields_for_search(),  
        query_type="semantic",  
        semantic_configuration_name="default",  
        top=topNDocuments,  
    )  
    results_list = [result for result in results if result.get("@search.score", 0) >= strictness]  
    results_list.sort(key=lambda x: x.get("@search.score", 0), reverse=True)  
    return results_list  
  
  
def get_query_embedding(query):  
    embedding_response = client.embeddings.create(  
        model="text-embedding-3-large", input=query, dimensions=1536  
    )  
    return embedding_response.data[0].embedding  
  
  
def keyword_vector_search(query, topNDocuments, index_name):  
    vector_k = int(topNDocuments)  
    query_embedding = get_query_embedding(query)  
    vector_query = {  
        "kind": "vector",  
        "vector": query_embedding,  
        "exhaustive": False,  
        "fields": "contentVector",  
        "weight": 0.5,  
        "k": vector_k,  
    }  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text="*",  
        vector_queries=[vector_query],  
        select=_select_fields_for_search(),  
        top=vector_k,  
    )  
    results_list = list(results)  
    if results_list and "@search.score" in results_list[0]:  
        results_list.sort(key=lambda x: x.get("@search.score", 0), reverse=True)  
    return results_list  
  
  
def hybrid_search_multiqueries(queries, per_search_top, fused_top, index_name, strictness=0.1):  
    queries = queries[:MAX_MULTIQUERY]  
    rrf_k = 60  
    fusion_scores = {}  
    fusion_docs = {}  
  
    t0 = time.perf_counter()  
    futures = {}  
    with ThreadPoolExecutor(max_workers=SEARCH_MAX_WORKERS) as executor:  
        for query in queries:  
            futures[executor.submit(keyword_search, query, per_search_top, index_name)] = (  
                "simple",  
                query,  
            )  
            futures[  
                executor.submit(  
                    keyword_semantic_search, query, per_search_top, index_name, strictness  
                )  
            ] = ("semantic", query)  
            futures[executor.submit(keyword_vector_search, query, per_search_top, index_name)] = (  
                "vector",  
                query,  
            )  
  
        for future in as_completed(futures):  
            search_type, query = futures[future]  
            try:  
                result_list = future.result()  
            except Exception as e:  
                print(f"{search_type} 検索エラー（query='{query}']:", e)  
                traceback.print_exc()  
                result_list = []  
  
            for idx, result in enumerate(result_list):  
                chunk_id = get_chunk_id_from_result(result)  
                # ★pm-sales: filepath 無し。doc_id は chunk_id（推奨）→ url → title  
                doc_id = chunk_id or result.get("url") or result.get("title")  
                if not doc_id:  
                    continue  
                contribution = 1 / (rrf_k + (idx + 1))  
                fusion_scores[doc_id] = fusion_scores.get(doc_id, 0) + contribution  
                if doc_id not in fusion_docs:  
                    fusion_docs[doc_id] = result  
  
    t1 = time.perf_counter()  
    total_tasks = len(queries) * 3  
    print(  
        f"[TIMING] search (hybrid, tasks={total_tasks}, workers={SEARCH_MAX_WORKERS}): {t1 - t0:.3f}s"  
    )  
  
    sorted_doc_ids = sorted(fusion_scores, key=lambda d: fusion_scores[d], reverse=True)  
    fused_results = []  
    for doc_id in sorted_doc_ids[: int(fused_top)]:  
        result = fusion_docs[doc_id]  
        result["fusion_score"] = fusion_scores[doc_id]  
        fused_results.append(result)  
    return fused_results  
  
  
def build_render_messages(messages):  
    """テンプレ表示用: assistant の content_html を都度生成（保存しない）"""  
    out = []  
    if not isinstance(messages, list):  
        return out  
    for m in messages:  
        if not isinstance(m, dict):  
            continue  
        nm = dict(m)  
        if nm.get("role") == "assistant":  
            nm["content_html"] = render_assistant_markdown_to_html(nm.get("content", ""))  
        else:  
            nm.pop("content_html", None)  
        out.append(nm)  
    return out  
  
  
@app.route("/", methods=["GET", "POST"])  
def index():  
    mode = session.get("conversation_mode", "qa")  
    if "default_system_message" not in session:  
        session["default_system_message"] = MODE_CONFIG[mode]["system_message"]  
        session.modified = True  
    if "sidebar_messages" not in session:  
        session["sidebar_messages"] = load_chat_history() or []  
        session.modified = True  
    if "current_chat_index" not in session:  
        start_new_chat()  
        session["show_all_history"] = False  
        session.modified = True  
    if "main_chat_messages" not in session:  
        idx = session.get("current_chat_index", 0)  
        sidebar = session.get("sidebar_messages", [])  
        if sidebar and idx < len(sidebar):  
            session["main_chat_messages"] = sidebar[idx].get("messages", [])  
        else:  
            session["main_chat_messages"] = []  
        session.modified = True  
    if "image_filenames" not in session:  
        session["image_filenames"] = []  
        session.modified = True  
    if "show_all_history" not in session:  
        session["show_all_history"] = False  
        session.modified = True  
    if "conversation_mode" not in session:  
        session["conversation_mode"] = "qa"  
        session.modified = True  
  
    # 互換/軽量化  
    try:  
        sidebar = session.get("sidebar_messages", [])  
        for c in sidebar:  
            ensure_chat_has_system_history(  
                c,  
                fallback_system_message=c.get(  
                    "system_message", session.get("default_system_message", "")  
                ),  
            )  
            ensure_chat_has_created_at(c, fallback_timestamp=c.get("timestamp", ""))  
            c["messages"] = strip_content_html_from_messages(c.get("messages", []))  
        session["sidebar_messages"] = sidebar  
        session.modified = True  
    except Exception:  
        pass  
  
    if request.method == "POST":  
        if "set_conversation_mode" in request.form:  
            mode = request.form.get("conversation_mode", "qa")  
            session["conversation_mode"] = mode  
            new_default = MODE_CONFIG[mode]["system_message"]  
            session["default_system_message"] = new_default  
  
            idx = session.get("current_chat_index", 0)  
            sidebar = session.get("sidebar_messages", [])  
            if sidebar and 0 <= idx < len(sidebar):  
                sidebar[idx]["system_message"] = new_default  
                append_system_message_history(sidebar[idx], new_default)  
                ensure_chat_has_created_at(  
                    sidebar[idx], fallback_timestamp=sidebar[idx].get("timestamp", "")  
                )  
                session["sidebar_messages"] = sidebar  
  
            session.modified = True  
            save_chat_history()  
            return redirect(url_for("index"))  
  
        if "set_system_message" in request.form:  
            sys_msg = request.form.get("system_message", "").strip()  
            session["default_system_message"] = sys_msg  
            idx = session.get("current_chat_index", 0)  
            sidebar = session.get("sidebar_messages", [])  
            if sidebar and idx < len(sidebar):  
                sidebar[idx]["system_message"] = sys_msg  
                append_system_message_history(sidebar[idx], sys_msg)  
                ensure_chat_has_created_at(  
                    sidebar[idx], fallback_timestamp=sidebar[idx].get("timestamp", "")  
                )  
                session["sidebar_messages"] = sidebar  
            session.modified = True  
            save_chat_history()  
            return redirect(url_for("index"))  
  
        if "new_chat" in request.form:  
            start_new_chat()  
            session["show_all_history"] = False  
            session.modified = True  
            return redirect(url_for("index"))  
  
        if "select_chat" in request.form:  
            selected_session = request.form.get("select_chat")  
            sidebar = session.get("sidebar_messages", [])  
            for idx, chat in enumerate(sidebar):  
                if chat.get("session_id") == selected_session:  
                    session["current_chat_index"] = idx  
                    session["main_chat_messages"] = strip_content_html_from_messages(  
                        chat.get("messages", [])  
                    )  
                    break  
            session.modified = True  
            return redirect(url_for("index"))  
  
        if "toggle_history" in request.form:  
            session["show_all_history"] = not session.get("show_all_history", False)  
            session.modified = True  
            return redirect(url_for("index"))  
  
        if "upload_images" in request.form:  
            if "images" in request.files and image_container_client:  
                files = request.files.getlist("images")  
                image_filenames = session.get("image_filenames", [])  
                for file in files:  
                    if file and file.filename != "":  
                        try:  
                            filename = secure_filename(file.filename)  
                            blob_client = image_container_client.get_blob_client(filename)  
                            file.stream.seek(0)  
                            blob_client.upload_blob(file.stream, overwrite=True)  
                            if filename not in image_filenames:  
                                image_filenames.append(filename)  
                        except Exception as e:  
                            print("画像アップロードエラー:", e)  
                            traceback.print_exc()  
                session["image_filenames"] = image_filenames  
                session.modified = True  
            return redirect(url_for("index"))  
  
        if "delete_image" in request.form:  
            delete_image_name = request.form.get("delete_image")  
            image_filenames = session.get("image_filenames", [])  
            image_filenames = [name for name in image_filenames if name != delete_image_name]  
            if image_container_client:  
                blob_client = image_container_client.get_blob_client(delete_image_name)  
                try:  
                    blob_client.delete_blob()  
                except Exception as e:  
                    print("画像削除エラー:", e)  
                    traceback.print_exc()  
            session["image_filenames"] = image_filenames  
            session.modified = True  
            return redirect(url_for("index"))  
  
    chat_history = build_render_messages(session.get("main_chat_messages", []))  
    sidebar_messages = session.get("sidebar_messages", [])  
  
    image_filenames = session.get("image_filenames", [])  
    images = []  
    if image_container_client:  
        for filename in image_filenames:  
            images.append({"name": filename, "url": url_for("get_image", filename=quote(filename))})  
  
    max_displayed_history = 6  
    max_total_history = 50  
    show_all_history = session.get("show_all_history", False)  
  
    current_sys_msg = session.get("default_system_message") or MODE_CONFIG[  
        session.get("conversation_mode", "qa")  
    ]["system_message"]  
    idx = session.get("current_chat_index", 0)  
    sidebar = session.get("sidebar_messages", [])  
    if sidebar and 0 <= idx < len(sidebar):  
        current_sys_msg = sidebar[idx].get("system_message", current_sys_msg)  
  
    current_session_id = ""  
    if sidebar and 0 <= idx < len(sidebar):  
        current_session_id = sidebar[idx].get("session_id", "")  
  
    return render_template(  
        "index.html",  
        chat_history=chat_history,  
        chat_sessions=sidebar_messages,  
        images=images,  
        show_all_history=show_all_history,  
        max_displayed_history=max_displayed_history,  
        max_total_history=max_total_history,  
        session=session,  
        current_system_message=current_sys_msg,  
        current_session_id=current_session_id,  
    )  
  
  
@app.route("/rewrite_queries", methods=["POST"])  
def rewrite_queries_endpoint():  
    data = request.get_json()  
    prompt = (data.get("prompt") or "").strip()  
    if not prompt:  
        return (  
            json.dumps({"ok": False, "error": "missing_prompt"}),  
            400,  
            {"Content-Type": "application/json"},  
        )  
  
    try:  
        base_messages = session.get("main_chat_messages", [])  
        temp_messages = list(base_messages) + [{"role": "user", "content": prompt}]  
        queries = rewrite_queries_for_search(temp_messages, prompt)  
        return (  
            json.dumps({"ok": True, "queries": queries[:MAX_MULTIQUERY]}),  
            200,  
            {"Content-Type": "application/json"},  
        )  
    except Exception as e:  
        print("rewrite_queries_endpoint エラー:", e)  
        traceback.print_exc()  
        return (  
            json.dumps({"ok": False, "error": "rewrite_failed"}),  
            500,  
            {"Content-Type": "application/json"},  
        )  
  
  
@app.route("/send_message", methods=["POST"])  
def send_message():  
    data = request.get_json()  
    prompt = data.get("prompt", "").strip()  
    if not prompt:  
        return (  
            json.dumps({"response": "", "search_query": [], "search_files": []}),  
            400,  
            {"Content-Type": "application/json"},  
        )  
  
    user_msg_id = str(uuid.uuid4())  
    messages = session.get("main_chat_messages", [])  
    messages.append({"role": "user", "content": prompt, "message_id": user_msg_id})  
    session["main_chat_messages"] = messages  
    session.modified = True  
  
    save_chat_history()  
  
    try:  
        mode = session.get("conversation_mode", "qa")  
        config = MODE_CONFIG.get(mode, MODE_CONFIG["qa"])  
  
        idx = session.get("current_chat_index", 0)  
        sidebar = session.get("sidebar_messages", [])  
        if sidebar and idx < len(sidebar) and sidebar[idx].get("system_message"):  
            system_msg = sidebar[idx]["system_message"]  
        else:  
            system_msg = session.get("default_system_message") or config["system_message"]  
  
        if sidebar and 0 <= idx < len(sidebar):  
            ensure_chat_has_system_history(sidebar[idx], fallback_system_message=system_msg)  
            ensure_chat_has_created_at(sidebar[idx], fallback_timestamp=sidebar[idx].get("timestamp", ""))  
            sidebar[idx]["messages"] = strip_content_html_from_messages(  
                sidebar[idx].get("messages", [])  
            )  
            session["sidebar_messages"] = sidebar  
            session.modified = True  
            save_chat_history()  
  
        max_ai_history_turns = 10  
        main_chat_messages = session.get("main_chat_messages", [])  
        recent = main_chat_messages[-(max_ai_history_turns * 3) :]  
        past_messages = [{"role": m.get("role"), "content": m.get("content", "")} for m in recent]  
  
        image_filenames = session.get("image_filenames", [])  
  
        # ------------- Programming モード（RAGなし） -------------  
        if mode == "programming":  
            messages_list = [{"role": "system", "content": system_msg}]  
            messages_list.extend(past_messages)  
  
            if image_filenames and image_container_client:  
                image_contents = []  
                for img_name in image_filenames:  
                    blob_client = image_container_client.get_blob_client(img_name)  
                    try:  
                        encoded_image = encode_image_from_blob(blob_client)  
                        ext = img_name.rsplit(".", 1)[-1].lower()  
                        if ext in ["jpg", "jpeg"]:  
                            mime_type = "image/jpeg"  
                        elif ext in ["png", "gif"]:  
                            mime_type = f"image/{ext}"  
                        else:  
                            mime_type = "application/octet-stream"  
                        data_url = f"data:{mime_type};base64,{encoded_image}"  
                        image_contents.append({"type": "image_url", "image_url": {"url": data_url}})  
                    except Exception as e:  
                        print("画像エンコードエラー:", e)  
                        traceback.print_exc()  
                messages_list.append({"role": "user", "content": image_contents})  
  
            extra_args = dict(config.get("extra_args", {}))  
  
            t0 = time.perf_counter()  
            response_obj = client.chat.completions.create(  
                model=config["model"],  
                messages=messages_list,  
                **extra_args,  
            )  
            t1 = time.perf_counter()  
            print(f"[TIMING] answer generation (mode=programming): {t1 - t0:.3f}s")  
  
            assistant_response_text = response_obj.choices[0].message.content or ""  
            assistant_response_text = normalize_math_blocks(assistant_response_text)  
            assistant_response_text = normalize_symbol_definitions(assistant_response_text)  
  
            assistant_response_html = render_assistant_markdown_to_html(assistant_response_text)  
  
            assistant_msg_id = str(uuid.uuid4())  
            messages.append(  
                {  
                    "role": "assistant",  
                    "content": assistant_response_text,  
                    "message_id": assistant_msg_id,  
                }  
            )  
  
            session["main_chat_messages"] = messages  
            session.modified = True  
  
            sidebar = session.get("sidebar_messages", [])  
            if idx < len(sidebar):  
                sidebar[idx]["messages"] = strip_content_html_from_messages(messages)  
                if not sidebar[idx].get("first_assistant_message"):  
                    sidebar[idx]["first_assistant_message"] = assistant_response_text  
                session["sidebar_messages"] = sidebar  
                session.modified = True  
  
            save_chat_history()  
            session["assistant_responded"] = True  
            session.modified = True  
  
            return (  
                json.dumps(  
                    {  
                        "response": assistant_response_html,  
                        "search_query": [],  
                        "search_files": [],  
                        "assistant_message_id": assistant_msg_id,  
                        "assistant_message_index": len(messages) - 1,  
                    }  
                ),  
                200,  
                {"Content-Type": "application/json"},  
            )  
  
        # ------------- QA / Reasoning モード（RAGあり） -------------  
        pre_queries = data.get("pre_queries")  
        if isinstance(pre_queries, list) and pre_queries:  
            queries = [str(q).strip() for q in pre_queries if str(q).strip()]  
            queries = queries[:MAX_MULTIQUERY]  
        else:  
            queries = rewrite_queries_for_search(messages, prompt)  
  
        index_name = search_index_name  
        per_search_top = PER_SEARCH_TOP  
        fused_top = FUSED_TOP  
        strictness = 0.1  
  
        results_list = hybrid_search_multiqueries(  
            queries,  
            per_search_top=per_search_top,  
            fused_top=fused_top,  
            index_name=index_name,  
            strictness=strictness,  
        )  
  
        # ★Sources番号を results_list 順に固定付与（UI側にも使う）  
        for i, r in enumerate(results_list, start=1):  
            r["_source_no"] = i  
  
        # LLM用コンテキスト（最大15チャンク）  
        context_entries = []  
        for r in results_list:  
            source_no = int(r.get("_source_no", 0) or 0)  
            title = r.get("title", "不明")  
            content = (r.get("content", "") or "")  
            folder = extract_folder_from_result(r)  
            rel_path = extract_blob_path_from_result(r)  
  
            if folder:  
                entry = (  
                    f"[{source_no}] ファイル名: {title}\n"  
                    f"フォルダ名: {folder}\n"  
                    f"filepath: {rel_path}\n"  
                    f"内容: {content}"  
                )  
            else:  
                entry = (  
                    f"[{source_no}] ファイル名: {title}\n"  
                    f"filepath: {rel_path}\n"  
                    f"内容: {content}"  
                )  
            context_entries.append(entry)  
  
        context = "\n\n".join(context_entries)[:50000]  
  
        # UI用（使ったチャンクだけ） + ★ファイル単位で Sources番号を返す  
        file_groups: dict[str, dict] = {}  
        file_order: list[str] = []  
  
        for r in results_list:  
            title = r.get("title", "不明")  
            content = (r.get("content", "") or "")  
            folder = extract_folder_from_result(r)  
            rel_path = extract_blob_path_from_result(r)  
            chunk_id = get_chunk_id_from_result(r)  
            score = float(r.get("fusion_score", 0) or 0)  
            source_no = int(r.get("_source_no", 0) or 0)  
  
            # ★グルーピングキー：基本は rel_path（同一ファイルでまとまる）  
            file_key = rel_path or r.get("url") or title  
            if not file_key:  
                continue  
  
            if file_key not in file_groups:  
                ext = os.path.splitext(rel_path.lower())[1] if rel_path else ""  
                is_text = ext in TEXT_EXTENSIONS  
                url = build_doc_url(rel_path, is_text) if rel_path else ""  
  
                file_groups[file_key] = {  
                    "file_key": file_key,  
                    "title": title,  
                    "filepath": rel_path or "",  
                    "folder": folder,  
                    "url": url,  
                    "chunks": [],  
                    "source_nos_set": set(),  # ★内部用  
                }  
                file_order.append(file_key)  
  
            file_groups[file_key]["source_nos_set"].add(source_no)  
            file_groups[file_key]["chunks"].append(  
                {  
                    "chunk_id": chunk_id,  
                    "content": content,  
                    "score": score,  
                    "source_no": source_no,  # ★モーダル用  
                }  
            )  
  
        for gobj in file_groups.values():  
            gobj["chunks"].sort(key=lambda c: c.get("score", 0), reverse=True)  
  
        search_files = []  
        if main_container_client:  
            for fk in file_order:  
                gobj = file_groups[fk]  
                chunks_ui = [  
                    {  
                        "chunk_id": c.get("chunk_id", ""),  
                        "content": c.get("content", "") or "",  
                        "source_no": c.get("source_no", 0),  
                    }  
                    for c in (gobj.get("chunks") or [])  
                ]  
                source_nos = sorted([n for n in gobj.get("source_nos_set", set()) if n])  
  
                search_files.append(  
                    {  
                        "title": gobj.get("title", "不明"),  
                        "url": gobj.get("url", ""),  
                        "folder": gobj.get("folder", ""),  
                        "filepath": gobj.get("filepath", ""),  
                        "chunks": chunks_ui,  
                        "source_nos": source_nos,  # ★ファイル単位のSources番号一覧  
                    }  
                )  
  
        messages_list = [{"role": "system", "content": system_msg}]  
        messages_list.extend(past_messages)  
  
        if image_filenames and image_container_client:  
            image_contents = []  
            for img_name in image_filenames:  
                blob_client = image_container_client.get_blob_client(img_name)  
                try:  
                    encoded_image = encode_image_from_blob(blob_client)  
                    ext = img_name.rsplit(".", 1)[-1].lower()  
                    if ext in ["jpg", "jpeg"]:  
                        mime_type = "image/jpeg"  
                    elif ext in ["png", "gif"]:  
                        mime_type = f"image/{ext}"  
                    else:  
                        mime_type = "application/octet-stream"  
                    data_url = f"data:{mime_type};base64,{encoded_image}"  
                    image_contents.append({"type": "image_url", "image_url": {"url": data_url}})  
                except Exception as e:  
                    print("画像エンコードエラー:", e)  
                    traceback.print_exc()  
  
            messages_list.append(  
                {  
                    "role": "user",  
                    "content": [  
                        {  
                            "type": "text",  
                            "text": (  
                                "以下のコンテキスト（Sources番号付き）を参考にしてください。\n"  
                                "回答内では参照した箇所に対応する [n] を付けてください。\n\n"  
                                f"{context}"  
                            ),  
                        }  
                    ]  
                    + image_contents,  
                }  
            )  
        else:  
            messages_list.append(  
                {  
                    "role": "user",  
                    "content": (  
                        "以下のコンテキスト（Sources番号付き）を参考にしてください。\n"  
                        "回答内では参照した箇所に対応する [n] を付けてください。\n\n"  
                        f"{context}"  
                    ),  
                }  
            )  
  
        extra_args = dict(config.get("extra_args", {}))  
  
        t0 = time.perf_counter()  
        response_obj = client.chat.completions.create(  
            model=config["model"],  
            messages=messages_list,  
            **extra_args,  
        )  
        t1 = time.perf_counter()  
        print(f"[TIMING] answer generation (mode={mode}): {t1 - t0:.3f}s")  
  
        assistant_response_text = response_obj.choices[0].message.content or ""  
        assistant_response_text = normalize_math_blocks(assistant_response_text)  
        assistant_response_text = normalize_symbol_definitions(assistant_response_text)  
  
        assistant_response_html = render_assistant_markdown_to_html(assistant_response_text)  
  
        assistant_msg_id = str(uuid.uuid4())  
        messages.append(  
            {  
                "role": "assistant",  
                "content": assistant_response_text,  
                "message_id": assistant_msg_id,  
            }  
        )  
  
        session["main_chat_messages"] = messages  
        session.modified = True  
  
        sidebar = session.get("sidebar_messages", [])  
        if idx < len(sidebar):  
            sidebar[idx]["messages"] = strip_content_html_from_messages(messages)  
            if not sidebar[idx].get("first_assistant_message"):  
                sidebar[idx]["first_assistant_message"] = assistant_response_text  
            session["sidebar_messages"] = sidebar  
            session.modified = True  
  
        save_chat_history()  
        session["assistant_responded"] = True  
        session.modified = True  
  
        return (  
            json.dumps(  
                {  
                    "response": assistant_response_html,  
                    "search_query": queries[:MAX_MULTIQUERY],  
                    "search_files": search_files,  
                    "assistant_message_id": assistant_msg_id,  
                    "assistant_message_index": len(messages) - 1,  
                }  
            ),  
            200,  
            {"Content-Type": "application/json"},  
        )  
  
    except Exception as e:  
        print("チャット応答エラー:", e)  
        traceback.print_exc()  
        flash(f"エラーが発生しました: {e}", "error")  
        session["assistant_responded"] = True  
        session.modified = True  
        return (  
            json.dumps({"response": f"エラーが発生しました: {e}", "search_query": [], "search_files": []}),  
            500,  
            {"Content-Type": "application/json"},  
        )  
  
  
# ========= フィードバック保存API =========  
@app.route("/feedback", methods=["POST"])  
def submit_feedback():  
    data = request.get_json()  
    if not data:  
        return (json.dumps({"ok": False, "error": "invalid_json"}), 400, {"Content-Type": "application/json"})  
  
    session_id = data.get("session_id")  
    rating = data.get("rating")  
    comment = (data.get("comment") or "").strip()  
    message_id = data.get("message_id")  
    message_index = data.get("message_index")  
  
    if rating not in ("helpful", "unhelpful"):  
        return (json.dumps({"ok": False, "error": "invalid_rating"}), 400, {"Content-Type": "application/json"})  
    if not session_id:  
        return (json.dumps({"ok": False, "error": "missing_session_id"}), 400, {"Content-Type": "application/json"})  
  
    try:  
        comment = bleach.clean(comment, tags=[], attributes={}, strip=True)  
    except Exception:  
        pass  
  
    with lock:  
        sidebar = session.get("sidebar_messages", [])  
        target_chat = None  
        target_idx = None  
        for i, chat in enumerate(sidebar):  
            if chat.get("session_id") == session_id:  
                target_chat = chat  
                target_idx = i  
                break  
        if not target_chat:  
            return (json.dumps({"ok": False, "error": "chat_not_found"}), 404, {"Content-Type": "application/json"})  
  
        ensure_chat_has_created_at(target_chat, fallback_timestamp=target_chat.get("timestamp", ""))  
  
        msgs = strip_content_html_from_messages(target_chat.get("messages", []))  
        target_chat["messages"] = msgs  
  
        target_msg = None  
        if message_id:  
            for m in msgs:  
                if m.get("role") == "assistant" and m.get("message_id") == message_id:  
                    target_msg = m  
                    break  
        elif isinstance(message_index, int) and 0 <= message_index < len(msgs):  
            m = msgs[message_index]  
            if m.get("role") == "assistant":  
                target_msg = m  
  
        if not target_msg:  
            return (json.dumps({"ok": False, "error": "message_not_found"}), 404, {"Content-Type": "application/json"})  
  
        fb = {  
            "rating": rating,  
            "comment": comment,  
            "submitted_by": g.get("current_user") or get_authenticated_user(),  
            "submitted_name": session.get("user_name", "anonymous"),  
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),  
        }  
        target_msg["feedback"] = fb  
  
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()  
        if UPDATE_TIMESTAMP_ON_FEEDBACK:  
            target_chat["timestamp"] = now_iso  
  
        if session.get("current_chat_index") == target_idx:  
            main_msgs = strip_content_html_from_messages(session.get("main_chat_messages", []))  
            if message_id:  
                for m in main_msgs:  
                    if m.get("role") == "assistant" and m.get("message_id") == message_id:  
                        m["feedback"] = fb  
                        break  
            elif isinstance(message_index, int) and 0 <= message_index < len(main_msgs):  
                if main_msgs[message_index].get("role") == "assistant":  
                    main_msgs[message_index]["feedback"] = fb  
            session["main_chat_messages"] = main_msgs  
  
        sidebar[target_idx]["messages"] = msgs  
        session["sidebar_messages"] = sidebar  
        session.modified = True  
  
        if cosmos_container is not None:  
            try:  
                user_id = g.get("current_user") or get_authenticated_user()  
                user_name = session.get("user_name", "anonymous")  
  
                existing = None  
                try:  
                    existing = cosmos_container.read_item(item=target_chat["session_id"], partition_key=user_id)  
                except Exception:  
                    existing = None  
  
                if existing and not UPDATE_TIMESTAMP_ON_FEEDBACK:  
                    ts_to_save = existing.get("timestamp")  
                else:  
                    ts_to_save = target_chat.get("timestamp") or now_iso  
  
                item = {  
                    "id": target_chat["session_id"],  
                    "user_id": user_id,  
                    "user_name": user_name,  
                    "session_id": target_chat["session_id"],  
                    "messages": msgs,  
                    "system_message": target_chat.get(  
                        "system_message",  
                        session.get(  
                            "default_system_message",  
                            MODE_CONFIG[session.get("conversation_mode", "qa")]["system_message"],  
                        ),  
                    ),  
                    "system_message_history": target_chat.get("system_message_history", []),  
                    "first_assistant_message": target_chat.get("first_assistant_message", ""),  
                    "created_at": (existing.get("created_at") if existing else None) or target_chat.get("created_at"),  
                    "timestamp": ts_to_save,  
                }  
                cosmos_container.upsert_item(item)  
            except Exception as e:  
                print("フィードバック保存エラー（Cosmos）:", e)  
                traceback.print_exc()  
  
    return (json.dumps({"ok": True}), 200, {"Content-Type": "application/json"})  
  
  
# ========= Blob中継 =========  
@app.route("/view_txt/<container>/<path:blobname>")  
def view_txt(container, blobname):  
    blobname = unquote(blobname)  
    if not blob_service_client:  
        return Response("ストレージ未初期化", status=500)  
    validate_container_and_path(container, blobname)  
    bc = blob_service_client.get_blob_client(container=container, blob=blobname)  
    txt_bytes = bc.download_blob().readall()  
    try:  
        txt_str = txt_bytes.decode("utf-8")  
    except UnicodeDecodeError:  
        txt_str = txt_bytes.decode("cp932", errors="ignore")  
    return Response(  
        txt_str,  
        mimetype="text/plain; charset=utf-8",  
        headers={  
            "Content-Disposition": f'inline; filename="download.txt"; filename*=UTF-8\'\'{quote(os.path.basename(blobname))}'  
        },  
    )  
  
  
@app.route("/download_txt/<container>/<path:blobname>")  
def download_txt(container, blobname):  
    blobname = unquote(blobname)  
    if not blob_service_client:  
        return Response("ストレージ未初期化", status=500)  
    validate_container_and_path(container, blobname)  
    bc = blob_service_client.get_blob_client(container=container, blob=blobname)  
    txt_bytes = bc.download_blob().readall()  
    try:  
        txt_str = txt_bytes.decode("utf-8")  
    except UnicodeDecodeError:  
        txt_str = txt_bytes.decode("cp932", errors="ignore")  
    bom = b"\xef\xbb\xbf"  
    buf = io.BytesIO(bom + txt_str.encode("utf-8"))  
    filename = os.path.basename(blobname)  
    ascii_filename = "download.txt"  
    response = send_file(  
        buf,  
        as_attachment=True,  
        download_name=ascii_filename,  
        mimetype="text/plain; charset=utf-8",  
    )  
    response.headers["Content-Disposition"] = (  
        f'attachment; filename="{ascii_filename}"; filename*=UTF-8\'\'{quote(filename)}'  
    )  
    return response  
  
  
@app.route("/download_blob/<container>/<path:blobname>")  
def download_blob(container, blobname):  
    blobname = unquote(blobname)  
    if not blob_service_client:  
        return Response("ストレージ未初期化", status=500)  
    validate_container_and_path(container, blobname)  
    bc = blob_service_client.get_blob_client(container=container, blob=blobname)  
    data = bc.download_blob().readall()  
    filename = os.path.basename(blobname)  
    content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"  
    return send_file(  
        io.BytesIO(data),  
        as_attachment=True,  
        download_name=filename,  
        mimetype=content_type,  
    )  
  
  
@app.route("/image/<path:filename>")  
def get_image(filename):  
    filename = unquote(filename)  
    if not image_container_client:  
        return Response("画像コンテナ未初期化", status=500)  
    validate_blob_path(filename)  
    bc = image_container_client.get_blob_client(filename)  
    data = bc.download_blob().readall()  
    content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"  
    return Response(data, mimetype=content_type)  
  
  
if __name__ == "__main__":  
    app.run(debug=IS_LOCAL, host="0.0.0.0")  