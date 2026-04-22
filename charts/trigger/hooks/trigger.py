from http.server import BaseHTTPRequestHandler, HTTPServer
import json

EXAMPLE_SENSOR = {
  "apiVersion": "argoproj.io/v1alpha1",
  "kind": "Sensor",
  "metadata": {
    "name": "amqp" # Add identifier
  },
  "spec": {
    "template":
      {"serviceAccountName": "operate-workflow-sa"},
    "dependencies": [],
    "triggers": [ # This should a list of all triggers of this type
      {"template":
        {"name": "amqp-workflow-trigger"},
        "argoWorkflow": {
          "source": {
            "resource": {
              "apiVersion": "argoproj.io/v1alpha1",
              "kind": "Workflow",
              "metadata":
                {"generateName": "auto-amqp-workflow-"},
              "spec":
                {"serviceAccountName": "argo-workflow",
                 "workflowTemplateRef": {
                   "name": "example-template"
                 }
                },
            }
          },

          "parameters":
            [{
              "src": {
                "dependencyName": "test-dep",
                "dataKey": "body"
              },
              "dest": "spec.arguments.parameters.0.value"
            }]
        }
      },
    ]
  }
}

sensorBase = {
  "apiVersion": "argoproj.io/v1alpha1",
  "kind": "Sensor",
  "metadata": {
    "name": "automated-workflow-triggers"
  },
  "spec": {
    "template":
      {"serviceAccountName": "operate-workflow-sa"},
    "dependencies": [],
    "triggers": []
  }
}



class Controller(BaseHTTPRequestHandler):
  def sync(self, parent, related, children):
    # Compute status based on observed state.

    triggers = []
    dependencies = []

    for dlsTrigger in related:
      spec = dlsTrigger.get("spec", {})
      name = dlsTrigger.get("metadata", {}).get("name")
      template = spec.get("template")
      triggerType = spec.get("triggerType")
      parameters = spec.get("parameters", [])

      trigger = {"template":
        {"name": "amqp-workflow-trigger"},
        "argoWorkflow": {
          "operation": "submit",
          "source": {
            "resource": {
              "apiVersion": "argoproj.io/v1alpha1",
              "kind": "Workflow",
              "metadata":
                {"generateName": f"{template}-event-"},
              "spec":
                {"serviceAccountName": "operate-workflow-sa",
                 "workflowTemplateRef": {
                   "name": template
                 }
                },
            }
          },

          "parameters":
            [{
              "src": {
                "dependencyName": "test-dep",
                "dataKey": "body"
              },
              "dest": "spec.arguments.parameters.0.value"
            }]
        }
      }




    

    desired_children = []

    desired_status = {
      ""
    }


    return {"status": desired_status, "children": desired_pods}

  def do_POST(self):
    if self.path == '/sync':
      # Serve the sync() function as a JSON webhook.
      observed = json.loads(self.rfile.read(int(self.headers.get("content-length"))))
      desired = self.sync(observed["parent"], observed["children"])

      self.send_response(200)
      self.send_header("Content-type", "application/json")
      self.end_headers()
      self.wfile.write(json.dumps(desired).encode())
    elif self.path == '/customize':
    else:
      c


HTTPServer(("", 80), Controller).serve_forever()
