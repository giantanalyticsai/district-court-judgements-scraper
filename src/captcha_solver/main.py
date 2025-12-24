# CAPTCHA solver using ONNX model
# Adapted from: https://huggingface.co/spaces/Acetde/captchabreaker/tree/main
import torch
import onnx
import onnxruntime as rt
from torchvision import transforms as T
from src.captcha_solver.tokenizer_base import Tokenizer
from PIL import Image
from pathlib import Path

# Model file path relative to this module
model_file = Path(__file__).parent / "captcha.onnx"
img_size = (32, 128)
charset = r"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"
tokenizer_base = Tokenizer(charset)


def get_transform(img_size):
    transforms = []
    transforms.extend([
        T.Resize(img_size, T.InterpolationMode.BICUBIC),
        T.ToTensor(),
        T.Normalize(0.5, 0.5),
    ])
    return T.Compose(transforms)


def to_numpy(tensor):
    return tensor.detach().cpu().numpy() if tensor.requires_grad else tensor.cpu().numpy()


def initialize_model(model_path):
    transform = get_transform(img_size)
    onnx_model = onnx.load(str(model_path))
    onnx.checker.check_model(onnx_model)
    ort_session = rt.InferenceSession(str(model_path))
    return transform, ort_session


def get_text(img_path):
    img_obj = Image.open(img_path)
    x = transform(img_obj.convert("RGB")).unsqueeze(0)
    ort_inputs = {ort_session.get_inputs()[0].name: to_numpy(x)}
    logits = ort_session.run(None, ort_inputs)[0]
    probs = torch.tensor(logits).softmax(-1)
    preds, probs = tokenizer_base.decode(probs)
    return preds[0]


transform, ort_session = initialize_model(model_file)

