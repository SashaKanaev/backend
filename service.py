from repository import PredictionRepository


def violation(verified,images):
    return not verified and images==0

class ModerationService:
    def __init__(self, repository: PredictionRepository) -> None:
        self.repository = repository

    def predict(self, item_id: int, is_verified_seller: bool, images_qty: int) -> bool:
        has_violation = violation(is_verified_seller,images_qty)
        self.repository.save_prediction(item_id, has_violation)
        return has_violation
