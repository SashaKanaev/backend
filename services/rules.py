def violation(verified: bool, images: int) -> bool:
    return not verified and images == 0
