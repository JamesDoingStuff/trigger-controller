from http.server import BaseHTTPRequestHandler, HTTPServer
import json

EXAMPLE_SENSOR = {
  "apiVersion": "argoproj.io/v1alpha1",
  "kind": "Sensor",
  "metadata": {
    "name": "amqp" # Add identifier/type
  },
  "spec": {
    "template":
      {"serviceAccountName": "operate-workflow-sa"},
    "dependencies": [],
    "triggers": [ # This should be a list of all triggers of this type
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
    "name": "automated-workflow-triggers" #Add trigger type
  },
  "spec": {
    "template":
      {"serviceAccountName": "operate-workflow-sa"},
    "dependencies": [],
    "triggers": []
  }
}



class Controller(BaseHTTPRequestHandler):
  def sync(self, parent: dict, related: dict, children: list[dict]):
    # Compute status based on observed state.

    triggers = []
    dependencies = []

    sourceTriggers: dict = related["Trigger.workflows.diamond.ac.uk/v1alpha1"]

    for dlsTrigger in sourceTriggers.values():
      spec: dict = dlsTrigger.get("spec", {})
      name: str = dlsTrigger.get("metadata", {}).get("name")
      template = spec.get("workflowTemplate")
      triggerType = dlsTrigger.get("metadata", {}).get("labels", {}).get("workflows.diamond.ac.uk/source")
      eventName = spec.get("eventName")
      userParameters: list[dict] = spec.get("parameters", [])

      dependencies.append({
        "name": name,
        "eventSourceName": triggerType,
        "eventName": eventName
      })

      sensorParams = []
      templateArgs = []

      for userParam in userParameters:
        sensorParams.append({
          "src": {
            "dependencyName": name,
            "dataKey": userParam.get("dataKey", "")
          },
          "dest": f"spec.arguments.parameters.{userParameters.index(userParam)}.value"
        })

        templateArgs.append({"name": userParam.get("name")})

      triggers.append({"template":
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
                {"serviceAccountName": "argo-workflow",
                 "workflowTemplateRef": {
                   "name": template,
                   "clusterScope": True
                 },
                 "arguments": {
                   "parameters": templateArgs
                 }
                },
            }
          },

          "parameters": sensorParams
        }
      })

    sensor = {
      "apiVersion": "argoproj.io/v1alpha1",
      "kind": "Sensor",
      "metadata": {
        "name": "automated-workflow-triggers" #Add trigger type
      },
      "spec": {
        "template":
          {"serviceAccountName": "operate-workflow-sa"},
        "dependencies": dependencies,
        "triggers": triggers
      }
    }

    print("Sensor: ", sensor)


    

    desired_children = [sensor]

    desired_status = {
      "triggers": len(triggers)
    }


    return {"status": desired_status, "children": desired_children}

  def customize(self):
    # if not sourceType:
    #   return []
    return [{
      "apiVersion": "workflows.diamond.ac.uk/v1alpha1",
      "resource": "triggers",
    }]

    

  def do_POST(self):
    if self.path == '/sync':
      # Serve the sync() function as a JSON webhook.
      observed = json.loads(self.rfile.read(int(self.headers.get("content-length"))))
      desired = self.sync(
        observed.get("parent"),
        observed.get("related", []),
        observed.get("children", [])
      )


      self.send_response(200)
      self.send_header("Content-type", "application/json")
      self.end_headers()
      self.wfile.write(json.dumps(desired).encode())
    elif self.path == '/customize':
      # request = json.loads(self.rfile.read(int(self.headers.get("content-length"))))
      # parent: dict = request["parent"]
      related = self.customize()

      self.send_response(200)
      self.send_header("Content-type", "application/json")
      self.end_headers()
      self.wfile.write(json.dumps({"relatedResources": related}).encode())
    else:
      self.send_response(401)
      self.send_header("Content-type", "application/json")
      self.end_headers()
      error_msg = {
        "error": "404",
        "endpoint": self.path
      }
      self.wfile.write(json.dumps(error_msg).encode("utf-8"))


HTTPServer(("", 80), Controller).serve_forever()
