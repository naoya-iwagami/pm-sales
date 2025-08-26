import os  
import json  
import base64  
import threading  
import datetime  
import uuid  
import traceback  
from flask import Flask, request, render_template, redirect, url_for, session, flash, send_file, Response  
from flask_session import Session  
from azure.search.documents import SearchClient  
from azure.core.credentials import AzureKeyCredential  
from azure.core.pipeline.transport import RequestsTransport  
from azure.cosmos import CosmosClient  
from openai import AzureOpenAI  
from PIL import Image  
import certifi  
from azure.storage.blob import BlobServiceClient, generate_blob_sas, BlobSasPermissions  
from werkzeug.utils import secure_filename  
import markdown2  
import io  
from urllib.parse import quote, unquote  
  
# ==== モードごとのデフォルトプロンプト・パラメータ ====  
MODE_CONFIG = {  
    "qa": {  
        "model": "gpt-4.1",  
        "extra_args": {"temperature": 0.2, "top_p": 0.8},  
        "system_message":  
        """あなたは社内ナレッジベースの専門家です。ユーザーの質問には、最新かつ正確な情報を日本語で簡潔に回答してください。  
    • 必要な場合のみ箇条書きを使用。  
    • 参照した文書があるときは本文中に [n] 形式で番号を付け、本文の最後に下記形式でまとめる。  
    Sources:[n] ファイル名／タイトル  
    • 思考過程や感情表現は出力しない。"""  
    },  
    "reasoning": {  
        "model": "o3",  
        "extra_args": {"reasoning_effort": "high"},  
        "system_message":  
        """あなたは研究者向け AI リサーチアシスタントです。提供された社内文書と会話履歴を基に段階的に推論を行い、最終的な結論を導いてください。  
  出力フォーマット  
  Step-by-step:  
  １…２…　…Conclusion: …Sources: [n] …  
  • 推論の過程は公開するが冗長になり過ぎないこと。  
  • 根拠が不足していると判断したら、その旨と追加で必要な情報を提示すること。"""  
    },  
    "programming": {  
        "model": "gpt-4.1",  
        "extra_args": {"temperature": 0.2, "top_p": 0.8},  
        "system_message":  
        """あなたはシニアソフトウェアエンジニアです。  
  ルール：  
  • ユーザーが明示的に要求しない限り、出力は日本語でなければなりません。  
  • 言語タグ（```python など）を付けた適切なマークダウンフェンスで囲まれた実行可能なコードを提供してください。  
  • 要点を説明する簡単な日本語のインラインコメントを追加してください。  
  • 潜在的な安全性またはセキュリティ上のリスクがある場合は、コードブロックの後に「⚠️注意」という見出しを付けて指摘してください。"""  
    }  
}  
  
app = Flask(__name__)  
app.secret_key = os.getenv('FLASK_SECRET_KEY', 'your-default-secret-key')  
app.config['SESSION_TYPE'] = 'filesystem'  
app.config['SESSION_FILE_DIR'] = '/tmp/flask_session'  
app.config['SESSION_PERMANENT'] = False  
Session(app)  
  
client = AzureOpenAI(  
    api_key=os.getenv("AZURE_OPENAI_KEY"),  
    api_version=os.getenv("AZURE_OPENAI_API_VERSION"),  
    azure_endpoint=os.getenv("AZURE_OPENAI_ENDPOINT")  
)  
  
search_service_endpoint = os.getenv("AZURE_SEARCH_ENDPOINT")  
search_service_key = os.getenv("AZURE_SEARCH_KEY")  
transport = RequestsTransport(verify=certifi.where())  
  
# 重要: 検索インデックス名とセマンティック設定名  
SEARCH_INDEX_NAME = os.getenv("AZURE_SEARCH_INDEX_NAME", "multimodal-rag-1756112817853")  
SEMANTIC_CONFIG_NAME = "multimodal-rag-1756112817853-semantic-configuration"  
  
cosmos_endpoint = os.getenv("AZURE_COSMOS_ENDPOINT")  
cosmos_key = os.getenv("AZURE_COSMOS_KEY")  
database_name = 'chatdb'  
container_name = 'personalchats'  
cosmos_client = CosmosClient(cosmos_endpoint, credential=cosmos_key)  
database = cosmos_client.get_database_client(database_name)  
container = database.get_container_client(container_name)  
  
blob_connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")  
blob_service_client = BlobServiceClient.from_connection_string(blob_connection_string)  
main_container_name = 'filetest11'  # ストレージのコンテナ名（検索インデックス名ではありません）  
main_container_client = blob_service_client.get_container_client(main_container_name)  
image_container_name = 'chatgpt-image'  
image_container_client = blob_service_client.get_container_client(image_container_name)  
  
lock = threading.Lock()  
  
@app.context_processor  
def inject_mode_config():  
    return dict(MODE_CONFIG=MODE_CONFIG)  
  
def extract_account_key(connection_string):  
    pairs = [s.split("=", 1) for s in connection_string.split(";") if "=" in s]  
    conn_dict = dict(pairs)  
    return conn_dict.get("AccountKey")  
  
def generate_sas_url(blob_client, blob_name):  
    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")  
    account_key = extract_account_key(connection_string)  
    start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=5)  
    expiry = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)  
    sas_token = generate_blob_sas(  
        account_name=blob_client.account_name,  
        container_name=blob_client.container_name,  
        blob_name=blob_name,  
        account_key=account_key,  
        permission=BlobSasPermissions(read=True),  
        expiry=expiry,  
        start=start  
    )  
    url = f"{blob_client.url}?{sas_token}"  
    return url  
  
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
                    if claim.get("typ") == "http://schemas.microsoft.com/identity/claims/objectidentifier":  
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
    session["user_id"] = "anonymous@example.com"  
    session["user_name"] = "anonymous"  
    return session["user_id"]  
  
def save_chat_history():  
    with lock:  
        try:  
            sidebar = session.get("sidebar_messages", [])  
            idx = session.get("current_chat_index", 0)  
            if idx < len(sidebar):  
                current = sidebar[idx]  
                user_id = get_authenticated_user()  
                user_name = session.get("user_name", "anonymous")  
                session_id = current.get("session_id")  
                item = {  
                    'id': session_id,  
                    'user_id': user_id,  
                    'user_name': user_name,  
                    'session_id': session_id,  
                    'messages': current.get("messages", []),  
                    'system_message': current.get("system_message", session.get("default_system_message",  
                        MODE_CONFIG[session.get("conversation_mode", "qa")]["system_message"])),  
                    'first_assistant_message': current.get("first_assistant_message", ""),  
                    'timestamp': datetime.datetime.now(datetime.timezone.utc).isoformat()  
                }  
                container.upsert_item(item)  
        except Exception as e:  
            print(f"チャット履歴保存エラー: {e}")  
            traceback.print_exc()  
  
def load_chat_history():  
    with lock:  
        user_id = get_authenticated_user()  
        sidebar_messages = []  
        try:  
            one_week_ago = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=7)).isoformat()  
            query = """  
                SELECT * FROM c  
                WHERE c.user_id = @user_id AND c.timestamp >= @one_week_ago  
                ORDER BY c.timestamp DESC  
            """  
            parameters = [  
                {"name": "@user_id", "value": user_id},  
                {"name": "@one_week_ago", "value": one_week_ago}  
            ]  
            items = container.query_items(  
                query=query, parameters=parameters, enable_cross_partition_query=True)  
            for item in items:  
                if 'session_id' in item:  
                    chat = {  
                        "session_id": item['session_id'],  
                        "messages": item.get("messages", []),  
                        "system_message": item.get("system_message", session.get('default_system_message',  
                            MODE_CONFIG[session.get('conversation_mode', 'qa')]['system_message'])),  
                        "first_assistant_message": item.get("first_assistant_message", ""),  
                    }  
                    sidebar_messages.append(chat)  
        except Exception as e:  
            print(f"チャット履歴読み込みエラー:", e)  
            traceback.print_exc()  
        return sidebar_messages  
  
def start_new_chat():  
    image_filenames = session.get("image_filenames", [])  
    for img_name in image_filenames:  
        blob_client = image_container_client.get_blob_client(img_name)  
        try:  
            blob_client.delete_blob()  
        except Exception as e:  
            print("画像削除エラー:", e)  
    session["image_filenames"] = []  
  
    new_session_id = str(uuid.uuid4())  
    mode = session.get('conversation_mode', 'qa')  
    system_message = MODE_CONFIG[mode]['system_message']  
    new_chat = {  
        "session_id": new_session_id,  
        "messages": [],  
        "first_assistant_message": "",  
        "system_message": session.get('default_system_message', system_message)  
    }  
    sidebar = session.get("sidebar_messages", [])  
    sidebar.insert(0, new_chat)  
    session["sidebar_messages"] = sidebar  
    session["current_chat_index"] = 0  
    session["main_chat_messages"] = []  
    session.modified = True  
  
def encode_image_from_blob(blob_client):  
    downloader = blob_client.download_blob()  
    image_data = downloader.readall()  
    return base64.b64encode(image_data).decode('utf-8')  
  
def rewrite_queries_for_search(messages, current_prompt):  
    max_query_history_turns = 3  
    filtered = [m for m in messages if m.get("role") in ("system", "user")]  
    history = []  
    for m in filtered[-(max_query_history_turns*2):]:  
        role = m.get("role")  
        content = m.get("content", "")  
        history.append(f"{role}:{content}")  
    context = "\n".join(history)  
    system_prompt = (  
        "あなたは社内文書検索クエリ生成AIです。\n"  
        "出力仕様・{\"queries\":[\"...\", \"...\"]} の JSON を 1 行で返す。"  
        "・各クエリは30文字以内、日本語主体、必要なら英語同義語併記。"  
        "・最大10件生成。"  
        "・説明・改行は禁止。"  
    )  
    user_prompt = f"history{{{context}}}\nendtaskユーザの意図を最もよく表す検索クエリを最大10件生成してください。"  
    result = client.chat.completions.create(  
        model="gpt-4.1-mini",  
        messages=[  
            {"role": "system", "content": system_prompt},  
            {"role": "user", "content": user_prompt},  
        ],  
        temperature=0.05,  
        top_p=0.8,  
        max_tokens=128,  
        stop=["}"]  
    )  
    text = result.choices[0].message.content.strip()  
    if not text.endswith("}"):  
        text += "}"  
    try:  
        queries_obj = json.loads(text)  
        if "queries" in queries_obj and isinstance(queries_obj["queries"], list):  
            queries = [q.strip() for q in queries_obj["queries"] if q.strip()]  
            queries = queries[:10]  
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
        credential=AzureKeyCredential(search_service_key),  
        transport=transport  
    )  
  
# 文字列キーワード検索（インデックスのフィールド名に合わせる）  
def keyword_search(query, topNDocuments, index_name):  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text=query,  
        search_fields=["document_title", "content_text", "content_path"],  
        select=["content_id", "document_title", "content_text", "content_path"],  
        query_type="simple",  
        top=topNDocuments  
    )  
    return list(results)  
  
# セマンティック検索（セマンティック設定名をインデックスに合わせる）  
def keyword_semantic_search(query, topNDocuments, index_name, strictness=0.1):  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text=query,  
        search_fields=["document_title", "content_text", "content_path"],  
        select=["content_id", "document_title", "content_text", "content_path"],  
        query_type="semantic",  
        semantic_configuration_name=SEMANTIC_CONFIG_NAME,  
        query_caption="extractive",  
        query_answer="extractive",  
        top=topNDocuments  
    )  
    results_list = [result for result in results if result.get("@search.score", 0) >= strictness]  
    results_list.sort(key=lambda x: x.get("@search.score", 0), reverse=True)  
    return results_list  
  
# クエリのベクトル埋め込み（3072次元に合わせて text-embedding-3-large を使用）  
def get_query_embedding(query):  
    embedding_response = client.embeddings.create(  
        model="text-embedding-3-large",  
        input=query  
    )  
    return embedding_response.data[0].embedding  
  
# ベクトル検索（フィールド名を content_embedding に変更）  
def keyword_vector_search(query, topNDocuments, index_name):  
    query_embedding = get_query_embedding(query)  
    vector_query = {  
        "kind": "vector",  
        "vector": query_embedding,  
        "exhaustive": True,  
        "fields": "content_embedding",  
        "weight": 0.5,  
        "k": topNDocuments  
    }  
    search_client = get_search_client(index_name)  
    results = search_client.search(  
        search_text="*",  
        vector_queries=[vector_query],  
        select=["content_id", "document_title", "content_text", "content_path"]  
    )  
    results_list = list(results)  
    if results_list and "@search.score" in results_list[0]:  
        results_list.sort(key=lambda x: x.get("@search.score", 0), reverse=True)  
    return results_list  
  
# RRF 融合（一意キー content_id を優先使用）  
def hybrid_search_multiqueries(queries, topNDocuments, index_name, strictness=0.1):  
    rrf_k = 60  
    fusion_scores = {}  
    fusion_docs = {}  
    for query in queries:  
        for result_list in [  
            keyword_search(query, topNDocuments=topNDocuments, index_name=index_name),  
            keyword_semantic_search(query, topNDocuments=topNDocuments, index_name=index_name, strictness=strictness),  
            keyword_vector_search(query, topNDocuments=topNDocuments, index_name=index_name)  
        ]:  
            for idx, result in enumerate(result_list):  
                doc_id = result.get("content_id") or result.get("content_path") or result.get("document_title")  
                if not doc_id:  
                    continue  
                contribution = 1 / (rrf_k + (idx + 1))  
                fusion_scores[doc_id] = fusion_scores.get(doc_id, 0) + contribution  
                if doc_id not in fusion_docs:  
                    fusion_docs[doc_id] = result  
    sorted_doc_ids = sorted(fusion_scores, key=lambda d: fusion_scores[d], reverse=True)  
    fused_results = []  
    for doc_id in sorted_doc_ids[:topNDocuments]:  
        result = fusion_docs[doc_id]  
        result["fusion_score"] = fusion_scores[doc_id]  
        fused_results.append(result)  
    return fused_results  
  
@app.route('/', methods=['GET', 'POST'])  
def index():  
    get_authenticated_user()  
  
    mode = session.get('conversation_mode', 'qa')  
    if "default_system_message" not in session:  
        session["default_system_message"] = MODE_CONFIG[mode]['system_message']  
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
  
    if request.method == 'POST':  
        if 'set_conversation_mode' in request.form:  
            mode = request.form.get("conversation_mode", "qa")  
            session["conversation_mode"] = mode  
            session["default_system_message"] = MODE_CONFIG[mode]['system_message']  
            idx = session.get("current_chat_index", 0)  
            sidebar = session.get("sidebar_messages", [])  
            if sidebar and idx < len(sidebar):  
                sidebar[idx]["system_message"] = session["default_system_message"]  
                session["sidebar_messages"] = sidebar  
            session.modified = True  
            return redirect(url_for('index'))  
  
        if 'set_system_message' in request.form:  
            sys_msg = request.form.get("system_message", "").strip()  
            session["default_system_message"] = sys_msg  
            idx = session.get("current_chat_index", 0)  
            sidebar = session.get("sidebar_messages", [])  
            if sidebar and idx < len(sidebar):  
                sidebar[idx]["system_message"] = session["default_system_message"]  
                session["sidebar_messages"] = sidebar  
            session.modified = True  
            return redirect(url_for('index'))  
  
        if 'new_chat' in request.form:  
            start_new_chat()  
            session["show_all_history"] = False  
            session.modified = True  
            return redirect(url_for('index'))  
  
        if 'select_chat' in request.form:  
            selected_session = request.form.get("select_chat")  
            sidebar = session.get("sidebar_messages", [])  
            for idx, chat in enumerate(sidebar):  
                if chat.get("session_id") == selected_session:  
                    session["current_chat_index"] = idx  
                    session["main_chat_messages"] = chat.get("messages", [])  
                    session["default_system_message"] = chat.get("system_message", MODE_CONFIG[session.get("conversation_mode", "qa")]["system_message"])  
                    break  
            session.modified = True  
            return redirect(url_for('index'))  
  
        if 'toggle_history' in request.form:  
            session["show_all_history"] = not session.get("show_all_history", False)  
            session.modified = True  
            return redirect(url_for('index'))  
  
        if 'upload_images' in request.form:  
            if 'images' in request.files:  
                files = request.files.getlist("images")  
                image_filenames = session.get("image_filenames", [])  
                for file in files:  
                    if file and file.filename != '':  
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
            return redirect(url_for('index'))  
  
        if 'delete_image' in request.form:  
            delete_image_name = request.form.get("delete_image")  
            image_filenames = session.get("image_filenames", [])  
            image_filenames = [name for name in image_filenames if name != delete_image_name]  
            blob_client = image_container_client.get_blob_client(delete_image_name)  
            try:  
                blob_client.delete_blob()  
            except Exception as e:  
                print("画像削除エラー:", e)  
                traceback.print_exc()  
            session["image_filenames"] = image_filenames  
            session.modified = True  
            return redirect(url_for('index'))  
  
    chat_history = session.get("main_chat_messages", [])  
    sidebar_messages = session.get("sidebar_messages", [])  
    image_filenames = session.get("image_filenames", [])  
    images = []  
    for filename in image_filenames:  
        blob_client = image_container_client.get_blob_client(filename)  
        image_url = blob_client.url  
        images.append({'name': filename, 'url': image_url})  
  
    max_displayed_history = 6  
    max_total_history = 50  
    show_all_history = session.get("show_all_history", False)  
  
    return render_template(  
        'index.html',  
        chat_history=chat_history,  
        chat_sessions=sidebar_messages,  
        images=images,  
        show_all_history=show_all_history,  
        max_displayed_history=max_displayed_history,  
        max_total_history=max_total_history,  
        session=session  
    )  
  
@app.route('/send_message', methods=['POST'])  
def send_message():  
    data = request.get_json()  
    prompt = data.get('prompt', '').strip()  
    if not prompt:  
        return json.dumps({'response': '', 'search_query': [], 'search_files': []}), 400, {'Content-Type': 'application/json'}  
  
    messages = session.get("main_chat_messages", [])  
    messages.append({"role": "user", "content": prompt})  
    session["main_chat_messages"] = messages  
    session.modified = True  
  
    save_chat_history()  
  
    try:  
        mode = session.get("conversation_mode", "qa")  
        config = MODE_CONFIG.get(mode, MODE_CONFIG["qa"])  
        system_msg = session.get("default_system_message") or config["system_message"]  
  
        idx = session.get("current_chat_index", 0)  
        sidebar = session.get("sidebar_messages", [])  
        if sidebar and idx < len(sidebar):  
            sidebar[idx]["system_message"] = system_msg  
            session["sidebar_messages"] = sidebar  
            session.modified = True  
  
        messages_list = []  
        messages_list.append({"role": "system", "content": system_msg})  
        max_ai_history_turns = 10  
        main_chat_messages = session.get("main_chat_messages", [])  
        filtered = [m for m in main_chat_messages if m.get("role") in ("system", "user")]  
        past_messages = filtered[-(max_ai_history_turns*2):]  
        messages_list.extend(past_messages)  
        image_filenames = session.get("image_filenames", [])  
  
        if mode == "programming":  
            if image_filenames:  
                image_contents = []  
                for img_name in image_filenames:  
                    blob_client = image_container_client.get_blob_client(img_name)  
                    try:  
                        encoded_image = encode_image_from_blob(blob_client)  
                        ext = img_name.rsplit('.', 1)[1].lower()  
                        mime_type = f"image/{ext}" if ext in ['png', 'jpeg', 'jpg', 'gif'] else 'application/octet-stream'  
                        data_url = f"data:{mime_type};base64,{encoded_image}"  
                        image_contents.append({  
                            "type": "image_url",  
                            "image_url": {"url": data_url}  
                        })  
                    except Exception as e:  
                        print("画像エンコードエラー:", e)  
                        traceback.print_exc()  
                messages_list.append({  
                    "role": "user",  
                    "content": image_contents  
                })  
            extra_args = dict(config.get("extra_args", {}))  
  
            response_obj = client.chat.completions.create(  
                model=config["model"],  
                messages=messages_list,  
                **extra_args  
            )  
            assistant_response = response_obj.choices[0].message.content  
  
            assistant_response_html = markdown2.markdown(  
                assistant_response,  
                extras=["tables", "fenced-code-blocks", "code-friendly", "break-on-newline", "cuddled-lists"]  
            )  
  
            messages.append({"role": "assistant", "content": assistant_response_html, "type": "html"})  
            session["main_chat_messages"] = messages  
            session.modified = True  
  
            if idx < len(sidebar):  
                sidebar[idx]["messages"] = messages  
                if not sidebar[idx].get("first_assistant_message"):  
                    sidebar[idx]["first_assistant_message"] = assistant_response  
                session["sidebar_messages"] = sidebar  
                session.modified = True  
  
            save_chat_history()  
            session["assistant_responded"] = True  
            session.modified = True  
  
            return json.dumps({  
                'response': assistant_response_html,  
                'search_query': [],  
                'search_files': []  
            }), 200, {'Content-Type': 'application/json'}  
  
        # ------ ここで応答モードのみクエリリライトせず速度最優先 ------  
        if mode == "qa":  
            queries = [prompt]  
        else:  
            queries = rewrite_queries_for_search(messages, prompt)  
        # --------------------------------------------------------------  
  
        index_name = SEARCH_INDEX_NAME  
        topNDocuments = 15  
        strictness = 0.1  
  
        results_list = hybrid_search_multiqueries(queries, topNDocuments=topNDocuments, index_name=index_name, strictness=strictness)  
  
        # 取得フィールド名に合わせてコンテキスト生成（Noneに安全）  
        context = "\n".join(  
            [f"ファイル名: {result.get('document_title') or '不明'}\n内容: {result.get('content_text') or ''}" for result in results_list]  
        )  
        context = context[:50000]  
  
        # 画面表示用のファイルリンク生成（content_path が None の場合に安全化）  
        search_files = []  
        for result in results_list:  
            content_path = result.get('content_path')  
            content_path = content_path if isinstance(content_path, str) else ''  
            title = result.get('document_title') or '不明'  
            content = result.get('content_text') or ''  
            if content_path and content_path.lower().endswith('.txt'):  
                url = url_for('download_txt',  
                              container=main_container_name,  
                              blobname=quote(content_path))  
            elif content_path:  
                blob_client = blob_service_client.get_blob_client(container=main_container_name, blob=content_path)  
                url = generate_sas_url(blob_client, content_path)  
            else:  
                url = ''  
            search_files.append({'title': title, 'content': content, 'url': url})  
  
        messages_list = [{"role": "system", "content": system_msg}]  
        messages_list.extend(past_messages)  
  
        if image_filenames:  
            image_contents = []  
            for img_name in image_filenames:  
                blob_client = image_container_client.get_blob_client(img_name)  
                try:  
                    encoded_image = encode_image_from_blob(blob_client)  
                    ext = img_name.rsplit('.', 1)[1].lower()  
                    mime_type = f"image/{ext}" if ext in ['png', 'jpeg', 'jpg', 'gif'] else 'application/octet-stream'  
                    data_url = f"data:{mime_type};base64,{encoded_image}"  
                    image_contents.append({  
                        "type": "image_url",  
                        "image_url": {"url": data_url}  
                    })  
                except Exception as e:  
                    print("画像エンコードエラー:", e)  
                    traceback.print_exc()  
            messages_list.append({  
                "role": "user",  
                "content": [{"type": "text", "text": f"以下のコンテキストを参考にしてください: {context}"}] + image_contents  
            })  
        else:  
            messages_list.append({  
                "role": "user",  
                "content": f"以下のコンテキストを参考にしてください: {context}"  
            })  
  
        extra_args = dict(config.get("extra_args", {}))  
        response_obj = client.chat.completions.create(  
            model=config["model"],  
            messages=messages_list,  
            **extra_args  
        )  
        assistant_response = response_obj.choices[0].message.content  
  
        assistant_response_html = markdown2.markdown(  
            assistant_response,  
            extras=["tables", "fenced-code-blocks", "code-friendly", "break-on-newline", "cuddled-lists"]  
        )  
  
        messages.append({"role": "assistant", "content": assistant_response_html, "type": "html"})  
        session["main_chat_messages"] = messages  
        session.modified = True  
  
        if idx < len(sidebar):  
            sidebar[idx]["messages"] = messages  
            if not sidebar[idx].get("first_assistant_message"):  
                sidebar[idx]["first_assistant_message"] = assistant_response  
            session["sidebar_messages"] = sidebar  
            session.modified = True  
  
        save_chat_history()  
        session["assistant_responded"] = True  
        session.modified = True  
  
        return json.dumps({  
            'response': assistant_response_html,  
            'search_query': [],  
            'search_files': search_files  
        }), 200, {'Content-Type': 'application/json'}  
  
    except Exception as e:  
        print("チャット応答エラー:", e)  
        traceback.print_exc()  
        flash(f"エラーが発生しました: {e}", "error")  
        session["assistant_responded"] = True  
        session.modified = True  
        return json.dumps({'response': f"エラーが発生しました: {e}", 'search_query': [], 'search_files': []}), 500, {'Content-Type': 'application/json'}  
  
@app.route("/view_txt/<container>/<path:blobname>")  
def view_txt(container, blobname):  
    blobname = unquote(blobname)  
    blob_client = blob_service_client.get_blob_client(container=container, blob=blobname)  
    txt_bytes = blob_client.download_blob().readall()  
    try:  
        txt_str = txt_bytes.decode("utf-8")  
    except UnicodeDecodeError:  
        txt_str = txt_bytes.decode("cp932", errors="ignore")  
    return Response(txt_str, mimetype="text/plain; charset=utf-8", headers={  
        "Content-Disposition": f'inline; filename="download.txt"; filename*=UTF-8\'\'{quote(os.path.basename(blobname))}'  
    })  
  
@app.route("/download_txt/<container>/<path:blobname>")  
def download_txt(container, blobname):  
    blobname = unquote(blobname)  
    blob_client = blob_service_client.get_blob_client(container=container, blob=blobname)  
    txt_bytes = blob_client.download_blob().readall()  
    try:  
        txt_str = txt_bytes.decode("utf-8")  
    except UnicodeDecodeError:  
        txt_str = txt_bytes.decode("cp932", errors="ignore")  
    bom = b'\xef\xbb\xbf'  
    buf = io.BytesIO(bom + txt_str.encode("utf-8"))  
    filename = os.path.basename(blobname)  
    ascii_filename = "download.txt"  
    response = send_file(  
        buf,  
        as_attachment=True,  
        download_name=ascii_filename,  
        mimetype="text/plain; charset=utf-8"  
    )  
    response.headers["Content-Disposition"] = (  
        f'attachment; filename="{ascii_filename}"; filename*=UTF-8\'\'{quote(filename)}'  
    )  
    return response  
  
if __name__ == '__main__':  
    app.run(debug=True, host='0.0.0.0')  