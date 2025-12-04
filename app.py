import os
from flask import Flask, render_template_string, request, Response, stream_with_context
from kubernetes import client, config
import requests
from datetime import datetime
import json


"""
本程序是一个基于 Flask 的轻量级 Web 应用，用于在 Kubernetes 集群中列出 FlinkDeployment（CRD）并提供可视化与异常查看能力。
核心功能概述：
- 数据来源：通过 Kubernetes CustomObjectsApi 读取 flink.apache.org/v1beta1 的 FlinkDeployment 列表。
- 筛选能力：支持通过 URL 参数 q 按名称关键字进行筛选。
- 资源展示：解析 JM/TM 资源配额以及集群状态中的总 CPU/内存（自动格式化为核数和 GiB）。
- WebUI 链接：根据 CR 中的 ingress.template 构造 WebUI 访问地址，同时拼接历史异常页面链接。
- 异常抓取：调用 Flink REST API /jobs/{jobId}/exceptions 接口获取 root-exception，并只展示最近 24 小时内的异常。
- 流式传输：采用 Server-Sent Events（SSE）逐条推送任务数据，前端增量渲染，末尾发送 done 事件用于结束与排序。
- 前端交互：使用 Bootstrap 渲染表格；按最新异常时间倒序排序；支持弹窗查看 root-exception 详情。
- 运行环境：优先加载 in-cluster 配置，失败则使用本地 kubeconfig。通过环境变量 NAMESPACE（默认 flink）、CLUSTER（默认“-”）配置命名空间与集群名。
- 接口说明：
  - GET /      返回页面与前端脚本（不直接加载数据）。
  - GET /stream 以 SSE 推送 JSON：{type:"job",data:{...}} 多条，最后发送 {type:"done"}。
- 错误处理：对 Kubernetes API、HTTP 请求与 JSON 解析进行健壮性处理，异常信息被截断并安全显示。
适用场景：无需部署繁重控制台的情况下，快速浏览 Flink 任务状态、资源与异常，支持集群内外调试与运维。
"""

NAMESPACE = os.environ.get("NAMESPACE", "flink")
CLUSTER = os.environ.get("CLUSTER", "-")

app = Flask(__name__)

# HTML 模板
TEMPLATE = """
<!DOCTYPE html>
<html lang="zh">
<head>
    <meta charset="UTF-8">
    <title>Flink Deployment 列表</title>
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.0/dist/css/bootstrap.min.css">
    <style>
        .container { max-width: 90%; }
        table { font-size: 0.95rem; }
        td pre { margin:0; font-size:0.75rem; white-space:pre-wrap; word-break:break-all;}
        /* 让异常弹窗最大占据屏幕宽度的 80% */
        #exceptionModal .modal-dialog { max-width: 80vw; }
        /* 避免横向滚动条，仅启用纵向滚动 */
        #exceptionContent { overflow-y: auto; overflow-x: hidden; }
    </style>
</head>
<body class="bg-light">
<div class="container py-4">
    <div class="d-flex justify-content-between align-items-center mb-3">
        <h2 class="mb-0">{{ cluster_name }}</h2>
        <a href="" class="btn btn-secondary">刷新</a>
    </div>

    <form method="get" action="" class="row g-2 mb-4">
        <div class="col-auto">
            <input type="text" name="q" value="{{ query }}" placeholder="任务名筛选..." class="form-control">
        </div>
        <div class="col-auto">
            <button type="submit" class="btn btn-primary">筛选</button>
        </div>
    </form>

    <table id="flinkTable" class="table table-hover table-bordered align-middle">
        <thead class="table-dark">
            <tr>
                <th>任务</th>
                <th>角色组</th>
                <th>创建时间</th>
                <th>当前状态</th>
                <th>JM资源</th>
                <th>TM资源</th>
                <th>总资源</th>
                <th>Web UI</th>
                <th>最新异常</th>
            </tr>
        </thead>
        <tbody id="flinkTableBody">
        <!-- 由前端通过 SSE 流式填充 -->
        </tbody>
    </table>
</div>

<!-- 异常弹窗 Modal -->
<div class="modal fade" id="exceptionModal" tabindex="-1" aria-labelledby="exceptionModalLabel" aria-hidden="true">
  <div class="modal-dialog modal-lg modal-dialog-centered">
    <div class="modal-content">
      <div class="modal-header bg-danger text-white">
        <h5 class="modal-title" id="exceptionModalLabel">root-exception</h5>
        <button type="button" class="btn-close btn-close-white" data-bs-dismiss="modal" aria-label="关闭"></button>
      </div>
      <div class="modal-body">
        <div id="exceptionJobName" class="fw-bold mb-2"></div>
        <pre id="exceptionContent" style="background:#f8d7da; color:#721c24; padding:1em; border-radius:6px; max-height:400px; overflow:auto;"></pre>
      </div>
      <div class="modal-footer">
        <button type="button" class="btn btn-secondary" data-bs-dismiss="modal">关闭</button>
      </div>
    </div>
  </div>
</div>
<script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.0/dist/js/bootstrap.bundle.min.js"></script>
<script>
  const clusterName = {{ cluster_name | tojson }};
  const queryValue = {{ query | tojson }};

  function createStatusBadge(status) {
    const span = document.createElement('span');
    span.className = 'badge ' + (status === 'RUNNING' ? 'bg-success' : 'bg-secondary');
    span.textContent = status;
    return span;
  }

  function appendJobRow(job) {
    const tbody = document.getElementById('flinkTableBody');
    const tr = document.createElement('tr');

    const tdName = document.createElement('td');
    tdName.textContent = job.name || '';
    tr.appendChild(tdName);

    const tdRole = document.createElement('td');
    tdRole.textContent = job.role || '-';
    tr.appendChild(tdRole);

    const tdCt = document.createElement('td');
    tdCt.textContent = job.creation_time || '';
    tr.appendChild(tdCt);

    const tdStatus = document.createElement('td');
    tdStatus.appendChild(createStatusBadge(job.status || 'UNKNOWN'));
    tr.appendChild(tdStatus);

    const tdJm = document.createElement('td');
    tdJm.textContent = job.jm_cpu + '核/' + job.jm_mem;
    tr.appendChild(tdJm);

    const tdTm = document.createElement('td');
    tdTm.textContent = job.tm_cpu + '核/' + job.tm_mem;
    tr.appendChild(tdTm);

    const tdTotal = document.createElement('td');
    tdTotal.textContent = job.pod_cpu + '核/' + job.pod_mem;
    tr.appendChild(tdTotal);

    const tdWeb = document.createElement('td');
    if (job.ingress) {
      const div = document.createElement('div');
      div.className = 'd-flex flex-wrap gap-2';
      const aWeb = document.createElement('a');
      aWeb.href = job.ingress;
      aWeb.target = '_blank';
      aWeb.className = 'btn btn-sm btn-primary';
      aWeb.textContent = 'WebUI';
      div.appendChild(aWeb);
      if (job.exception_url) {
        const aEx = document.createElement('a');
        aEx.href = job.exception_url;
        aEx.target = '_blank';
        aEx.className = 'btn btn-sm btn-outline-danger';
        aEx.textContent = 'HistoryException';
        div.appendChild(aEx);
      }
      tdWeb.appendChild(div);
    } else {
      const span = document.createElement('span');
      span.className = 'text-muted';
      span.textContent = '无';
      tdWeb.appendChild(span);
    }
    tr.appendChild(tdWeb);

    const tdRoot = document.createElement('td');
    if (job.root_exception && job.root_exception !== '-') {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-outline-danger btn-sm';
      btn.textContent = job.root_exception_time || '';
      btn.onclick = function () {
        showExceptionModal(job.name, job.root_exception);
      };
      tdRoot.appendChild(btn);
    } else {
      const span = document.createElement('span');
      span.className = 'text-muted';
      tdRoot.appendChild(span);
    }
    tr.dataset.rootExceptionTime = job.root_exception_time || '';
    tr.appendChild(tdRoot);

    tbody.appendChild(tr);
  }

  function sortRowsByExceptionTimeDesc() {
    const tbody = document.getElementById('flinkTableBody');
    const rows = Array.from(tbody.querySelectorAll('tr'));
    rows.sort((a, b) => {
      const ta = a.dataset.rootExceptionTime || '';
      const tb = b.dataset.rootExceptionTime || '';
      return (tb || '').localeCompare(ta || '');
    });
    rows.forEach(r => tbody.appendChild(r));
  }

  function startStream() {
    const es = new EventSource('/stream?q=' + encodeURIComponent(queryValue));
    es.onmessage = function (event) {
      try {
        const payload = JSON.parse((event.data || '').trim());
        if (payload.type === 'job' && payload.data) {
          appendJobRow(payload.data);
        } else if (payload.type === 'done') {
          sortRowsByExceptionTimeDesc();
          es.close();
        } else {
          // 非预期类型也打个日志，方便排查
          console.debug('Unknown SSE payload:', payload);
        }
      } catch (e) {
        console.error('解析 SSE 数据失败:', e, '原始数据:', event.data);
      }
    };
    es.onerror = function (err) {
      console.error('SSE 连接错误:', err);
      es.close();
    };
  }

  document.addEventListener('DOMContentLoaded', startStream);

  // 定义用于展示异常的函数
  function showExceptionModal(jobName, exceptionText) {
    try {
      const nameEl = document.getElementById('exceptionJobName');
      const contentEl = document.getElementById('exceptionContent');
      // 设置标题中的任务名
      nameEl.textContent = '任务：' + (jobName || '-');

      // 填充异常内容（保持换行）
      contentEl.textContent = (exceptionText || '-');
      // 显示弹窗
      const modalEl = document.getElementById('exceptionModal');
      const modal = bootstrap.Modal.getOrCreateInstance(modalEl);
      modal.show();
    } catch (e) {
      console.error('显示异常弹窗失败:', e);
    }
   }
 </script>
 </body>
 </html>
"""

# 初始化 k8s 客户端
def init_k8s_client():
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()

init_k8s_client()
k8s_api = client.CustomObjectsApi()

def run_kubectl():
    group = "flink.apache.org"
    version = "v1beta1"
    plural = "flinkdeployments"
    try:
        deployments = k8s_api.list_namespaced_custom_object(
            group=group,
            version=version,
            namespace=NAMESPACE,
            plural=plural
        )
        return deployments
    except Exception as e:
        print("K8s API error:", e)
        return None

def build_ingress_url(template_str, namespace, name):
    """根据 ingress.template 构造 URL"""
    if not template_str:
        return None
    url = template_str.replace("{{namespace}}", namespace).replace("{{name}}", name)
    url = url.replace("(/|$)(.*)", "/")  # 末尾替换成斜杠
    return "http://" + url

def fetch_root_exception(service_url: str, job_id: str) -> dict:
    """访问 Flink Job 异常接口获取 root-exception，返回 {'exception': str, 'time': str|None}；超出 1 小时的不显示"""
    if not service_url or not job_id:
        return {"exception": "-", "time": None}
    url = f"http://{service_url}/jobs/{job_id}/exceptions?maxExceptions=1"
    try:
        resp = requests.get(url, timeout=2)
        if resp.status_code != 200:
            return {"exception": "-", "time": None}
        data = resp.json()
        re_val = data.get("root-exception") or "-"
        if not re_val or re_val == "-":
            return {"exception": "-", "time": None}
        timestamp_val = data.get("timestamp") or "-"
        formatted_time = None
        if isinstance(timestamp_val, int) and timestamp_val > 0:
            now_ms = int(datetime.now().timestamp() * 1000)
            one_hour_ago_ms = now_ms - 3600 * 1000 * 24
            if timestamp_val < one_hour_ago_ms:
                return {"exception": "-", "time": None}
            formatted_time = datetime.fromtimestamp(timestamp_val / 1000).strftime("%Y-%m-%d %H:%M:%S")
        return {"exception": re_val, "time": formatted_time}
    except Exception as e:
        return {"exception": (str(e).split("\n")[0])[:160], "time": None}


def iter_flink_jobs(query: str):
    """生成器：流式构造 flink_jobs 列表元素"""
    query = (query or "").strip().lower()
    deployments = run_kubectl()
    if not deployments:
        return
    for item in deployments.get("items", []):
        metadata = item.get("metadata", {})
        name = metadata.get("name", "")
        if query and query not in name.lower():
            continue

        spec = item.get("spec", {})
        status = item.get("status", {})

        namespace = metadata.get("namespace", NAMESPACE)
        creation_time = metadata.get("creationTimestamp", "")

        role = spec.get("podTemplate", {}).get("spec", {}).get("nodeSelector", {}).get("kubernetes.io/role")
        job_status_state = status.get("jobStatus", {}).get("state", "UNKNOWN")
        job_id = status.get("jobStatus", {}).get("jobId")

        jm_res = spec.get("jobManager", {}).get("resource", {})
        jm_cpu = jm_res.get("cpu", "-")
        jm_mem = jm_res.get("memory", "-")

        tm_spec = spec.get("taskManager", {})
        tm_res = tm_spec.get("resource", {})
        tm_cpu = tm_res.get("cpu", "-")
        tm_mem = tm_res.get("memory", "-")

        pod_mem_raw = status.get("clusterInfo", {}).get("total-memory", "-1")
        pod_cpu_raw = status.get("clusterInfo", {}).get("total-cpu", "-1")
        pod_cpu = "-"
        try:
            pod_cpu_val = float(pod_cpu_raw)
            if pod_cpu_val >= 0:
                pod_cpu = f"{pod_cpu_val:.1f}"
        except Exception:
            pod_cpu = pod_cpu_raw

        pod_mem = "-"
        try:
            pod_mem_val = int(pod_mem_raw)
            if pod_mem_val >= 0:
                pod_mem = f"{pod_mem_val / (1024 ** 3):.0f}G"
        except Exception:
            pod_mem = pod_mem_raw

        ingress_template = spec.get("ingress", {}).get("template", "")
        ingress_url = build_ingress_url(ingress_template, namespace, name)

        service_url = name + "-rest:8081"
        root_exception_obj = fetch_root_exception(service_url, job_id) if job_id else {"exception": "-", "time": None}

        exception_url = None
        if ingress_url and job_id:
            exception_url = ingress_url + "#/job/running/" + job_id + "/exceptions"

        yield {
            "name": name,
            "role": role,
            "creation_time": creation_time,
            "status": job_status_state,
            "jm_cpu": jm_cpu,
            "jm_mem": jm_mem,
            "tm_cpu": tm_cpu,
            "tm_mem": tm_mem,
            "pod_cpu": pod_cpu,
            "pod_mem": pod_mem,
            "ingress": ingress_url,
            "exception_url": exception_url,
            "root_exception": root_exception_obj["exception"],
            "root_exception_time": root_exception_obj["time"],
        }


@app.route("/")
def index():
    # 只负责返回空表格 + JS，数据通过 /stream SSE 流式下发
    query = request.args.get("q", "").strip()
    return render_template_string(TEMPLATE, flink_jobs=[], query=query, cluster_name=CLUSTER)


@app.route("/stream")
def stream():
    """SSE 流式输出 flink_jobs"""
    query = request.args.get("q", "").strip()

    @stream_with_context
    def generate():
        # 逐条发送
        has_job = False
        for job in iter_flink_jobs(query):
            has_job = True
            payload = {"type": "job", "data": job}
            # 单行 JSON + SSE 标准格式：以 \\n\\n 结尾
            json_str = json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
            yield f"data: {json_str}\n\n"
        # 无论是否有 job，都发送 done 事件，方便前端结束
        done_payload = {"type": "done"}
        done_json_str = json.dumps(done_payload, ensure_ascii=False, separators=(',', ':'))
        yield f"data: {done_json_str}\n\n"

    resp = Response(
        generate(),
        mimetype="text/event-stream",
    )
    resp.headers["Cache-Control"] = "no-cache"
    resp.headers["Connection"] = "keep-alive"
    resp.headers["X-Accel-Buffering"] = "no"
    resp.direct_passthrough = False
    return resp


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
